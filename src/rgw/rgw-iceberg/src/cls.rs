use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema as ArrowSchema, SchemaRef};
use datafusion::datasource::MemTable;
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::{
    Expr, FunctionArguments, Ident, ObjectNamePart, SelectItem, SetExpr, Statement, TableFactor,
    Value, ValueWithSpan,
};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::Parser;
use iceberg::spec::Schema as IcebergSchema;
use serde::{Deserialize, Serialize};
use tonic::Status;

// ============================================================================
// Column-Level Security (CLS) & Masking Policy Data Model
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum GrantEffect {
    Allow,
    Deny,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnGrant {
    pub principal: String,
    pub effect: GrantEffect,
    #[serde(default)]
    pub all_columns: bool,
    #[serde(default)]
    pub field_ids: Vec<i32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnMaskBinding {
    pub policy_name: String,
    #[serde(default)]
    pub namespace: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableClsPolicy {
    #[serde(default = "default_cls_version")]
    pub version: u32,
    #[serde(default)]
    pub grants: Vec<ColumnGrant>,
    /// Keyed by stringified Iceberg `field_id` (e.g. `"4"`) so column renames never bypass masks.
    #[serde(default)]
    pub column_masks: BTreeMap<String, ColumnMaskBinding>,
}

fn default_cls_version() -> u32 {
    1
}

impl Default for TableClsPolicy {
    fn default() -> Self {
        Self {
            version: 1,
            grants: Vec::new(),
            column_masks: BTreeMap::new(),
        }
    }
}

impl TableClsPolicy {
    pub fn is_empty(&self) -> bool {
        self.grants.is_empty() && self.column_masks.is_empty()
    }

    pub fn from_json_str(raw: &str) -> Result<Self, String> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Ok(Self::default());
        }
        serde_json::from_str(trimmed).map_err(|e| format!("Corrupt cls_policy_json: {e}"))
    }

    pub fn to_json_string(&self) -> String {
        if self.is_empty() {
            return String::new();
        }
        serde_json::to_string(self).unwrap_or_default()
    }

    /// Required `mp/<ns>/<name>` Percolator keys for every currently attached column mask.
    pub fn required_masking_policy_keys(&self) -> Vec<String> {
        let mut keys = BTreeSet::new();
        for b in self.column_masks.values() {
            keys.insert(masking_policy_percolator_key(&b.namespace, &b.policy_name));
        }
        keys.into_iter().collect()
    }

    /// Apply `GRANT SELECT [(cols)] TO principal` or `DENY SELECT [(cols)] TO principal`.
    pub fn apply_grant_or_deny(
        &mut self,
        principal: &str,
        effect: GrantEffect,
        all_columns: bool,
        field_ids: &[i32],
    ) {
        let norm_p = normalize_principal(principal);
        if let Some(existing) = self
            .grants
            .iter_mut()
            .find(|g| g.principal == norm_p && g.effect == effect)
        {
            if all_columns {
                existing.all_columns = true;
                existing.field_ids.clear();
            } else if !existing.all_columns {
                let mut set: BTreeSet<i32> = existing.field_ids.iter().copied().collect();
                for &fid in field_ids {
                    set.insert(fid);
                }
                existing.field_ids = set.into_iter().collect();
            }
        } else {
            let mut fids: Vec<i32> = if all_columns {
                Vec::new()
            } else {
                let set: BTreeSet<i32> = field_ids.iter().copied().collect();
                set.into_iter().collect()
            };
            fids.sort_unstable();
            self.grants.push(ColumnGrant {
                principal: norm_p,
                effect,
                all_columns,
                field_ids: fids,
            });
        }
    }

    /// Apply `REVOKE [SELECT|DENY|ALL] [(cols)] FROM principal`.
    /// When revoking specific columns from a principal with `all_columns = true`,
    /// expands `all_columns` against `all_schema_field_ids` minus the revoked IDs.
    pub fn apply_revoke(
        &mut self,
        principal: &str,
        target_effect: Option<GrantEffect>, // None => ALL (both ALLOW & DENY)
        revoke_all_columns: bool,
        field_ids: &[i32],
        all_schema_field_ids: &[i32],
    ) {
        let norm_p = normalize_principal(principal);
        let remove_set: HashSet<i32> = field_ids.iter().copied().collect();

        for g in &mut self.grants {
            if g.principal != norm_p {
                continue;
            }
            if let Some(eff) = target_effect {
                if g.effect != eff {
                    continue;
                }
            }
            if revoke_all_columns {
                g.all_columns = false;
                g.field_ids.clear();
            } else if g.all_columns {
                g.all_columns = false;
                let mut remaining: Vec<i32> = all_schema_field_ids
                    .iter()
                    .copied()
                    .filter(|fid| !remove_set.contains(fid))
                    .collect();
                remaining.sort_unstable();
                remaining.dedup();
                g.field_ids = remaining;
            } else {
                g.field_ids.retain(|fid| !remove_set.contains(fid));
            }
        }
        self.grants.retain(|g| g.all_columns || !g.field_ids.is_empty());
    }

    pub fn set_column_mask(&mut self, field_id: i32, namespace: Vec<String>, policy_name: String) {
        self.column_masks.insert(
            field_id.to_string(),
            ColumnMaskBinding {
                policy_name,
                namespace,
            },
        );
    }

    pub fn unset_column_mask(&mut self, field_id: i32) -> bool {
        self.column_masks.remove(&field_id.to_string()).is_some()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MaskingPolicyDef {
    #[serde(default)]
    pub ns_levels: Vec<String>,
    pub name: String,
    pub param_name: String,
    pub param_type: String,
    pub return_type: String,
    pub body_expr: String,
    #[serde(default)]
    pub created_by: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct CallerClsContext {
    pub principal: String,
    #[serde(default)]
    pub account_id: String,
    #[serde(default)]
    pub user_id: String,
    #[serde(default)]
    pub tenant: String,
    #[serde(default)]
    pub is_root: bool,
    #[serde(default)]
    pub is_admin: bool,
    #[serde(default)]
    pub has_account: bool,
    #[serde(default)]
    pub owner_account_id: String,
}

impl CallerClsContext {
    pub fn is_owner_or_admin(&self) -> bool {
        let same_account =
            self.owner_account_id.is_empty() || self.account_id == self.owner_account_id;
        self.is_admin || (same_account && (self.is_root || !self.has_account))
    }

    pub fn short_user_name(&self) -> String {
        if let Some((_, tail)) = self.principal.rsplit_once(":user/") {
            return tail.rsplit('/').next().unwrap_or(tail).to_string();
        }
        if let Some((_, tail)) = self.principal.rsplit_once(":role/") {
            return tail.rsplit('/').next().unwrap_or(tail).to_string();
        }
        if !self.user_id.is_empty() {
            return self.user_id.clone();
        }
        self.principal.clone()
    }

    pub fn short_role_name(&self) -> String {
        if let Some((_, tail)) = self.principal.rsplit_once(":role/") {
            return tail.rsplit('/').next().unwrap_or(tail).to_string();
        }
        if let Some((_, tail)) = self.principal.rsplit_once(":assumed-role/") {
            return tail.split('/').next().unwrap_or("").to_string();
        }
        String::new()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedMask {
    pub field_id: i32,
    pub column_name: String,
    pub policy_name: String,
    pub param_name: String,
    pub return_type: String,
    pub body_expr: String,
}

#[derive(Debug, Clone)]
pub struct EffectiveColumnPolicy {
    pub allowed_field_ids: HashSet<i32>,
    pub denied_field_ids: HashSet<i32>,
    pub allowed_column_names: Vec<String>,
    pub denied_column_names: HashSet<String>,
    pub denied_column_names_lower: HashSet<String>,
    pub masks_by_field_id: HashMap<i32, ResolvedMask>,
    pub masks_by_column: HashMap<String, ResolvedMask>,
    pub is_restricted_for_vending: bool,
}

impl EffectiveColumnPolicy {
    pub fn is_column_denied(&self, col_name: &str) -> bool {
        self.denied_column_names.contains(col_name)
            || self
                .denied_column_names_lower
                .contains(&col_name.to_ascii_lowercase())
    }

    pub fn masks_for_columns(&self, cols: &[String]) -> Vec<ResolvedMask> {
        let mut out = Vec::new();
        for c in cols {
            if let Some(m) = self.masks_by_column.get(c) {
                out.push(m.clone());
            }
        }
        out
    }
}

// ============================================================================
// Helper Functions
// ============================================================================

pub fn masking_policy_percolator_key(ns_levels: &[String], policy_name: &str) -> String {
    let encoded_ns = ns_levels.join("\x1f");
    format!("mp/{encoded_ns}/{policy_name}")
}

pub fn normalize_principal(p: &str) -> String {
    let t = p.trim();
    if t.eq_ignore_ascii_case("PUBLIC") {
        "PUBLIC".to_string()
    } else {
        t.to_string()
    }
}

fn wildcard_match(pat: &str, text: &str) -> bool {
    let pb = pat.as_bytes();
    let tb = text.as_bytes();
    let (mut pi, mut ti) = (0usize, 0usize);
    let mut star_p: Option<usize> = None;
    let mut star_t = 0usize;
    while ti < tb.len() {
        if pi < pb.len() && (pb[pi] == b'?' || pb[pi] == tb[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < pb.len() && pb[pi] == b'*' {
            star_p = Some(pi);
            pi += 1;
            star_t = ti;
        } else if let Some(sp) = star_p {
            pi = sp + 1;
            star_t += 1;
            ti = star_t;
        } else {
            return false;
        }
    }
    while pi < pb.len() && pb[pi] == b'*' {
        pi += 1;
    }
    pi == pb.len()
}

/// Mirrors C++ `cls_principal_matches` in `rgw_iceberg_auth.cc`.
pub fn principal_matches(rule_principal: &str, ctx: &CallerClsContext) -> bool {
    if rule_principal.is_empty() {
        return false;
    }
    if rule_principal == "*" || rule_principal.eq_ignore_ascii_case("PUBLIC") {
        return true;
    }
    if !ctx.account_id.is_empty() {
        let acct_root = format!("arn:aws:iam::{}:root", ctx.account_id);
        let acct_star = format!("arn:aws:iam::{}:*", ctx.account_id);
        if rule_principal == acct_root || rule_principal == acct_star {
            return true;
        }
    }

    let mut candidates = Vec::new();
    if !ctx.principal.is_empty() {
        candidates.push(ctx.principal.clone());
    }
    if !ctx.user_id.is_empty() {
        candidates.push(ctx.user_id.clone());
        if !ctx.tenant.is_empty() {
            candidates.push(format!("{}${}", ctx.tenant, ctx.user_id));
        }
    }

    let has_glob = rule_principal.contains('*') || rule_principal.contains('?');
    for cand in &candidates {
        if cand == rule_principal {
            return true;
        }
        if has_glob && wildcard_match(rule_principal, cand) {
            return true;
        }
    }
    false
}

/// Resolve the caller's effective column permissions and column masks for an Iceberg table.
/// Rules are evaluated strictly by Iceberg `field_id` so column renames never bypass CLS.
pub fn resolve_effective_cls(
    ctx: &CallerClsContext,
    schema: &IcebergSchema,
    policy: &TableClsPolicy,
    masking_policies: &[MaskingPolicyDef],
) -> Result<EffectiveColumnPolicy, Status> {
    let fields = schema.as_struct().fields();
    let all_field_ids: HashSet<i32> = fields.iter().map(|f| f.id).collect();
    let is_owner_admin = ctx.is_owner_or_admin();

    let allowed_field_ids: HashSet<i32> = if is_owner_admin || policy.grants.is_empty() {
        all_field_ids.clone()
    } else {
        let any_allow_on_table = policy
            .grants
            .iter()
            .any(|g| g.effect == GrantEffect::Allow && (g.all_columns || !g.field_ids.is_empty()));

        let mut caller_all_allow = false;
        let mut caller_allow_ids: HashSet<i32> = HashSet::new();
        let mut caller_all_deny = false;
        let mut caller_deny_ids: HashSet<i32> = HashSet::new();

        for g in &policy.grants {
            if !principal_matches(&g.principal, ctx) {
                continue;
            }
            match g.effect {
                GrantEffect::Allow => {
                    if g.all_columns {
                        caller_all_allow = true;
                    } else {
                        for &fid in &g.field_ids {
                            caller_allow_ids.insert(fid);
                        }
                    }
                }
                GrantEffect::Deny => {
                    if g.all_columns {
                        caller_all_deny = true;
                    } else {
                        for &fid in &g.field_ids {
                            caller_deny_ids.insert(fid);
                        }
                    }
                }
            }
        }

        let mut base = if any_allow_on_table {
            if caller_all_allow {
                all_field_ids.clone()
            } else {
                caller_allow_ids
                    .into_iter()
                    .filter(|id| all_field_ids.contains(id))
                    .collect()
            }
        } else {
            all_field_ids.clone()
        };

        if caller_all_deny {
            base.clear();
        } else {
            base.retain(|id| !caller_deny_ids.contains(id));
        }
        base
    };

    let denied_field_ids: HashSet<i32> = all_field_ids
        .difference(&allowed_field_ids)
        .copied()
        .collect();

    let mut allowed_column_names = Vec::new();
    let mut denied_column_names = HashSet::new();
    let mut denied_column_names_lower = HashSet::new();
    let mut masks_by_field_id = HashMap::new();
    let mut masks_by_column = HashMap::new();

    for f in fields {
        if allowed_field_ids.contains(&f.id) {
            allowed_column_names.push(f.name.clone());
            if let Some(binding) = policy.column_masks.get(&f.id.to_string()) {
                let mp = masking_policies
                    .iter()
                    .find(|p| p.name == binding.policy_name && p.ns_levels == binding.namespace)
                    .ok_or_else(|| {
                        Status::internal(format!(
                            "Fail-closed: masking policy '{}' attached to column '{}' (field_id={}) was not found",
                            binding.policy_name, f.name, f.id
                        ))
                    })?;
                let rm = ResolvedMask {
                    field_id: f.id,
                    column_name: f.name.clone(),
                    policy_name: mp.name.clone(),
                    param_name: mp.param_name.clone(),
                    return_type: mp.return_type.clone(),
                    body_expr: mp.body_expr.clone(),
                };
                masks_by_field_id.insert(f.id, rm.clone());
                masks_by_column.insert(f.name.clone(), rm);
            }
        } else {
            denied_column_names.insert(f.name.clone());
            denied_column_names_lower.insert(f.name.to_ascii_lowercase());
        }
    }

    let is_restricted_for_vending =
        !is_owner_admin && (!denied_field_ids.is_empty() || !policy.column_masks.is_empty());

    Ok(EffectiveColumnPolicy {
        allowed_field_ids,
        denied_field_ids,
        allowed_column_names,
        denied_column_names,
        denied_column_names_lower,
        masks_by_field_id,
        masks_by_column,
        is_restricted_for_vending,
    })
}

// ============================================================================
// SQL Masking Expression Validation, Rewriting & DataFusion Execution
// ============================================================================

fn parse_single_expr(expr_sql: &str) -> Result<Expr, String> {
    let wrapped = format!("SELECT ({expr_sql})");
    let dialect = GenericDialect {};
    let mut stmts = Parser::parse_sql(&dialect, &wrapped)
        .map_err(|e| format!("Invalid masking SQL expression '{expr_sql}': {e}"))?;
    if stmts.len() != 1 {
        return Err("Masking policy body must be a single scalar SQL expression".to_string());
    }
    let Statement::Query(q) = stmts.remove(0) else {
        return Err("Masking policy body must be a scalar SQL expression".to_string());
    };
    let SetExpr::Select(sel) = *q.body else {
        return Err("Masking policy body must be a scalar SQL expression".to_string());
    };
    if sel.projection.len() != 1 {
        return Err("Masking policy body must be a single scalar SQL expression".to_string());
    }
    match &sel.projection[0] {
        SelectItem::UnnamedExpr(e) => Ok(e.clone()),
        _ => Err("Masking policy body must be an unnamed scalar SQL expression".to_string()),
    }
}

fn check_no_subqueries(expr: &Expr) -> Result<(), String> {
    match expr {
        Expr::Subquery(_) | Expr::InSubquery { .. } | Expr::Exists { .. } => {
            Err("Subqueries are not permitted inside masking policy expressions".to_string())
        }
        Expr::Nested(inner) | Expr::UnaryOp { expr: inner, .. } | Expr::IsNull(inner)
        | Expr::IsNotNull(inner) | Expr::IsTrue(inner) | Expr::IsFalse(inner)
        | Expr::IsNotTrue(inner) | Expr::IsNotFalse(inner)
        | Expr::Cast { expr: inner, .. } => check_no_subqueries(inner),
        Expr::BinaryOp { left, right, .. } => {
            check_no_subqueries(left)?;
            check_no_subqueries(right)
        }
        Expr::Between { expr, low, high, .. } => {
            check_no_subqueries(expr)?;
            check_no_subqueries(low)?;
            check_no_subqueries(high)
        }
        Expr::InList { expr, list, .. } => {
            check_no_subqueries(expr)?;
            for item in list {
                check_no_subqueries(item)?;
            }
            Ok(())
        }
        Expr::Like { expr, pattern, .. } | Expr::ILike { expr, pattern, .. } => {
            check_no_subqueries(expr)?;
            check_no_subqueries(pattern)
        }
        Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            if let Some(op) = operand {
                check_no_subqueries(op)?;
            }
            for cw in conditions {
                check_no_subqueries(&cw.condition)?;
                check_no_subqueries(&cw.result)?;
            }
            if let Some(el) = else_result {
                check_no_subqueries(el)?;
            }
            Ok(())
        }
        Expr::Function(f) => {
            if let FunctionArguments::List(arg_list) = &f.args {
                for arg in &arg_list.args {
                    if let datafusion::sql::sqlparser::ast::FunctionArg::Unnamed(
                        datafusion::sql::sqlparser::ast::FunctionArgExpr::Expr(e),
                    ) = arg
                    {
                        check_no_subqueries(e)?;
                    }
                }
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn str_lit_expr(s: &str) -> Expr {
    Expr::Value(ValueWithSpan {
        value: Value::SingleQuotedString(s.to_string()),
        span: datafusion::sql::sqlparser::tokenizer::Span::empty(),
    })
}

fn bool_lit_expr(b: bool) -> Expr {
    Expr::Value(ValueWithSpan {
        value: Value::Boolean(b),
        span: datafusion::sql::sqlparser::tokenizer::Span::empty(),
    })
}

fn rewrite_expr_ast(
    expr: Expr,
    param_name: &str,
    target_col_name: &str,
    ctx: &CallerClsContext,
) -> Result<Expr, String> {
    match expr {
        Expr::Identifier(id) => {
            if id.value.eq_ignore_ascii_case(param_name) {
                Ok(Expr::Identifier(Ident::with_quote('"', target_col_name)))
            } else {
                Ok(Expr::Identifier(id))
            }
        }
        Expr::Function(mut f) => {
            let fname = f
                .name
                .0
                .iter()
                .filter_map(|p| match p {
                    ObjectNamePart::Identifier(id) => Some(id.value.as_str()),
                    _ => None,
                })
                .collect::<Vec<_>>()
                .join(".")
                .to_ascii_uppercase();
            let is_zero_arg = match &f.args {
                FunctionArguments::None => true,
                FunctionArguments::List(l) => l.args.is_empty(),
                _ => false,
            };
            if is_zero_arg {
                match fname.as_str() {
                    "CURRENT_PRINCIPAL" => return Ok(str_lit_expr(&ctx.principal)),
                    "CURRENT_USER" => return Ok(str_lit_expr(&ctx.short_user_name())),
                    "CURRENT_ROLE" => return Ok(str_lit_expr(&ctx.short_role_name())),
                    "CURRENT_ACCOUNT" => return Ok(str_lit_expr(&ctx.account_id)),
                    "IS_ADMIN" => return Ok(bool_lit_expr(ctx.is_owner_or_admin())),
                    "IS_ROOT" => {
                        let same_acct = ctx.owner_account_id.is_empty()
                            || ctx.account_id == ctx.owner_account_id;
                        return Ok(bool_lit_expr(same_acct && (ctx.is_root || !ctx.has_account)));
                    }
                    _ => {}
                }
            }
            if let FunctionArguments::List(ref mut arg_list) = f.args {
                for arg in &mut arg_list.args {
                    if let datafusion::sql::sqlparser::ast::FunctionArg::Unnamed(
                        datafusion::sql::sqlparser::ast::FunctionArgExpr::Expr(ref mut e),
                    ) = arg
                    {
                        let owned = std::mem::replace(e, bool_lit_expr(false));
                        *e = rewrite_expr_ast(owned, param_name, target_col_name, ctx)?;
                    }
                }
            }
            Ok(Expr::Function(f))
        }
        Expr::Nested(inner) => Ok(Expr::Nested(Box::new(rewrite_expr_ast(
            *inner,
            param_name,
            target_col_name,
            ctx,
        )?))),
        Expr::UnaryOp { op, expr: inner } => Ok(Expr::UnaryOp {
            op,
            expr: Box::new(rewrite_expr_ast(*inner, param_name, target_col_name, ctx)?),
        }),
        Expr::BinaryOp { left, op, right } => Ok(Expr::BinaryOp {
            left: Box::new(rewrite_expr_ast(*left, param_name, target_col_name, ctx)?),
            op,
            right: Box::new(rewrite_expr_ast(*right, param_name, target_col_name, ctx)?),
        }),
        Expr::IsNull(inner) => Ok(Expr::IsNull(Box::new(rewrite_expr_ast(
            *inner,
            param_name,
            target_col_name,
            ctx,
        )?))),
        Expr::IsNotNull(inner) => Ok(Expr::IsNotNull(Box::new(rewrite_expr_ast(
            *inner,
            param_name,
            target_col_name,
            ctx,
        )?))),
        Expr::Cast {
            kind,
            expr: inner,
            data_type,
            format,
        } => Ok(Expr::Cast {
            kind,
            expr: Box::new(rewrite_expr_ast(*inner, param_name, target_col_name, ctx)?),
            data_type,
            format,
        }),
        Expr::Between {
            expr: e,
            negated,
            low,
            high,
        } => Ok(Expr::Between {
            expr: Box::new(rewrite_expr_ast(*e, param_name, target_col_name, ctx)?),
            negated,
            low: Box::new(rewrite_expr_ast(*low, param_name, target_col_name, ctx)?),
            high: Box::new(rewrite_expr_ast(*high, param_name, target_col_name, ctx)?),
        }),
        Expr::InList {
            expr: e,
            list,
            negated,
        } => {
            let new_e = rewrite_expr_ast(*e, param_name, target_col_name, ctx)?;
            let mut new_list = Vec::with_capacity(list.len());
            for item in list {
                new_list.push(rewrite_expr_ast(item, param_name, target_col_name, ctx)?);
            }
            Ok(Expr::InList {
                expr: Box::new(new_e),
                list: new_list,
                negated,
            })
        }
        Expr::Like {
            negated,
            any,
            expr: e,
            pattern,
            escape_char,
        } => Ok(Expr::Like {
            negated,
            any,
            expr: Box::new(rewrite_expr_ast(*e, param_name, target_col_name, ctx)?),
            pattern: Box::new(rewrite_expr_ast(*pattern, param_name, target_col_name, ctx)?),
            escape_char,
        }),
        Expr::ILike {
            negated,
            any,
            expr: e,
            pattern,
            escape_char,
        } => Ok(Expr::ILike {
            negated,
            any,
            expr: Box::new(rewrite_expr_ast(*e, param_name, target_col_name, ctx)?),
            pattern: Box::new(rewrite_expr_ast(*pattern, param_name, target_col_name, ctx)?),
            escape_char,
        }),
        Expr::Case {
            case_token,
            end_token,
            operand,
            mut conditions,
            else_result,
        } => {
            let new_op = match operand {
                Some(op) => Some(Box::new(rewrite_expr_ast(
                    *op,
                    param_name,
                    target_col_name,
                    ctx,
                )?)),
                None => None,
            };
            for cw in &mut conditions {
                let c_owned = std::mem::replace(&mut cw.condition, bool_lit_expr(false));
                let r_owned = std::mem::replace(&mut cw.result, bool_lit_expr(false));
                cw.condition = rewrite_expr_ast(c_owned, param_name, target_col_name, ctx)?;
                cw.result = rewrite_expr_ast(r_owned, param_name, target_col_name, ctx)?;
            }
            let new_else = match else_result {
                Some(el) => Some(Box::new(rewrite_expr_ast(
                    *el,
                    param_name,
                    target_col_name,
                    ctx,
                )?)),
                None => None,
            };
            Ok(Expr::Case {
                case_token,
                end_token,
                operand: new_op,
                conditions,
                else_result: new_else,
            })
        }
        other => Ok(other),
    }
}

pub fn rewrite_masking_expr_for_column(
    body_expr: &str,
    param_name: &str,
    target_col_name: &str,
    ctx: &CallerClsContext,
) -> Result<String, String> {
    let ast = parse_single_expr(body_expr)?;
    check_no_subqueries(&ast)?;
    let rewritten = rewrite_expr_ast(ast, param_name, target_col_name, ctx)?;
    Ok(rewritten.to_string())
}

pub fn arrow_type_to_sql_cast(dt: &DataType) -> String {
    match dt {
        DataType::Boolean => "BOOLEAN".to_string(),
        DataType::Int8 => "TINYINT".to_string(),
        DataType::Int16 => "SMALLINT".to_string(),
        DataType::Int32 => "INT".to_string(),
        DataType::Int64 => "BIGINT".to_string(),
        DataType::Float32 => "FLOAT".to_string(),
        DataType::Float64 => "DOUBLE".to_string(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "VARCHAR".to_string(),
        DataType::Date32 | DataType::Date64 => "DATE".to_string(),
        DataType::Timestamp(_, _) => "TIMESTAMP".to_string(),
        DataType::Decimal128(p, s) => format!("DECIMAL({p}, {s})"),
        DataType::Binary | DataType::LargeBinary => "VARBINARY".to_string(),
        _ => "VARCHAR".to_string(),
    }
}

pub fn sql_type_name_to_arrow(ty: &str) -> Result<DataType, String> {
    let up = ty.trim().to_ascii_uppercase();
    match up.as_str() {
        "STRING" | "VARCHAR" | "TEXT" | "CHAR" | "UTF8" => Ok(DataType::Utf8),
        "INT" | "INTEGER" | "INT4" | "INT32" => Ok(DataType::Int32),
        "BIGINT" | "LONG" | "INT8" | "INT64" => Ok(DataType::Int64),
        "FLOAT" | "REAL" | "FLOAT32" => Ok(DataType::Float32),
        "DOUBLE" | "DOUBLE PRECISION" | "FLOAT64" => Ok(DataType::Float64),
        "BOOL" | "BOOLEAN" => Ok(DataType::Boolean),
        "DATE" => Ok(DataType::Date32),
        "TIMESTAMP" | "TIMESTAMPTZ" => Ok(DataType::Timestamp(
            arrow_schema::TimeUnit::Microsecond,
            None,
        )),
        "BINARY" | "VARBINARY" | "BYTES" => Ok(DataType::Binary),
        _ if up.starts_with("VARCHAR(") || up.starts_with("CHAR(") => Ok(DataType::Utf8),
        _ => Err(format!("Unsupported masking policy type '{ty}'")),
    }
}

pub fn types_compatible_for_mask(col_dt: &DataType, policy_type_str: &str) -> bool {
    let Ok(pol_dt) = sql_type_name_to_arrow(policy_type_str) else {
        return false;
    };
    match (col_dt, &pol_dt) {
        (DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View, DataType::Utf8) => true,
        (DataType::Int32 | DataType::Int64, DataType::Int32 | DataType::Int64) => true,
        (DataType::Float32 | DataType::Float64, DataType::Float32 | DataType::Float64) => true,
        (DataType::Boolean, DataType::Boolean) => true,
        (DataType::Date32 | DataType::Date64, DataType::Date32) => true,
        (DataType::Timestamp(_, _), DataType::Timestamp(_, _)) => true,
        (DataType::Binary | DataType::LargeBinary, DataType::Binary) => true,
        _ => col_dt == &pol_dt,
    }
}

/// Validate a masking policy expression at `CREATE MASKING POLICY` / `ALTER MASKING POLICY` time
/// by executing it in DataFusion against a 1-row dummy batch of the declared parameter type.
pub async fn validate_masking_policy_expr(
    param_name: &str,
    param_type: &str,
    return_type: &str,
    body_expr: &str,
) -> Result<(), Status> {
    let param_dt = sql_type_name_to_arrow(param_type).map_err(Status::invalid_argument)?;
    let ret_dt = sql_type_name_to_arrow(return_type).map_err(Status::invalid_argument)?;

    let dummy_ctx = CallerClsContext {
        principal: "arn:aws:iam::000000000000:user/validator".to_string(),
        account_id: "000000000000".to_string(),
        user_id: "validator".to_string(),
        is_root: false,
        is_admin: false,
        has_account: true,
        owner_account_id: "000000000000".to_string(),
        tenant: String::new(),
    };

    let rewritten = rewrite_masking_expr_for_column(body_expr, param_name, param_name, &dummy_ctx)
        .map_err(Status::invalid_argument)?;

    let sample_col: ArrayRef = match &param_dt {
        DataType::Utf8 => Arc::new(arrow_array::StringArray::from(vec![Some("123-45-6789")])),
        DataType::Int32 => Arc::new(arrow_array::Int32Array::from(vec![Some(42)])),
        DataType::Int64 => Arc::new(arrow_array::Int64Array::from(vec![Some(42i64)])),
        DataType::Float32 => Arc::new(arrow_array::Float32Array::from(vec![Some(42.5f32)])),
        DataType::Float64 => Arc::new(arrow_array::Float64Array::from(vec![Some(42.5f64)])),
        DataType::Boolean => Arc::new(arrow_array::BooleanArray::from(vec![Some(true)])),
        DataType::Date32 => Arc::new(arrow_array::Date32Array::from(vec![Some(19000)])),
        DataType::Timestamp(_, _) => {
            Arc::new(arrow_array::TimestampMicrosecondArray::from(vec![Some(
                1_700_000_000_000_000i64,
            )]))
        }
        DataType::Binary => Arc::new(arrow_array::BinaryArray::from_opt_vec(vec![Some(b"abc")])),
        _ => Arc::new(arrow_array::StringArray::from(vec![Some("sample")])),
    };

    let schema = Arc::new(ArrowSchema::new(vec![Field::new(
        param_name, param_dt, true,
    )]));
    let batch = RecordBatch::try_new(schema.clone(), vec![sample_col])
        .map_err(|e| Status::internal(e.to_string()))?;
    let mem = MemTable::try_new(schema, vec![vec![batch]])
        .map_err(|e| Status::internal(e.to_string()))?;
    let df_ctx = SessionContext::new();
    df_ctx
        .register_table("__mask_check", Arc::new(mem))
        .map_err(|e| Status::internal(e.to_string()))?;

    let ret_cast = arrow_type_to_sql_cast(&ret_dt);
    let sql = format!("SELECT CAST(({rewritten}) AS {ret_cast}) AS __out FROM __mask_check");
    let df = df_ctx.sql(&sql).await.map_err(|e| {
        Status::invalid_argument(format!("Invalid masking policy expression: {e}"))
    })?;
    let _ = df.collect().await.map_err(|e| {
        Status::invalid_argument(format!("Masking policy expression evaluation failed: {e}"))
    })?;
    Ok(())
}

/// Apply all active column masks to `batches` using DataFusion BEFORE any user filter/query runs!
/// Preserves the exact column order and field metadata of `schema` (marking masked fields nullable
/// if a mask expression can return NULL).
pub async fn apply_column_masks(
    batches: Vec<RecordBatch>,
    schema: SchemaRef,
    masks: &[ResolvedMask],
    ctx: &CallerClsContext,
) -> Result<(SchemaRef, Vec<RecordBatch>), Status> {
    if masks.is_empty() || batches.is_empty() {
        return Ok((schema, batches));
    }

    let mask_map: HashMap<&str, &ResolvedMask> = masks
        .iter()
        .map(|m| (m.column_name.as_str(), m))
        .collect();

    // Check if any column in `schema` actually has a mask attached.
    if !schema
        .fields()
        .iter()
        .any(|f| mask_map.contains_key(f.name().as_str()))
    {
        return Ok((schema, batches));
    }

    let mut select_items = Vec::with_capacity(schema.fields().len());
    let mut out_fields = Vec::with_capacity(schema.fields().len());

    for f in schema.fields() {
        let qname = format!("\"{}\"", f.name().replace('"', "\"\""));
        if let Some(m) = mask_map.get(f.name().as_str()) {
            let rewritten =
                rewrite_masking_expr_for_column(&m.body_expr, &m.param_name, f.name(), ctx)
                    .map_err(|e| Status::internal(format!("Mask rewrite error: {e}")))?;
            let cast_ty = arrow_type_to_sql_cast(f.data_type());
            select_items.push(format!("CAST(({rewritten}) AS {cast_ty}) AS {qname}"));
            // Masking policies may return NULL (e.g., `ELSE NULL`), so allow nullability.
            let mut out_f = (**f).clone();
            out_f = out_f.with_nullable(true);
            out_fields.push(Arc::new(out_f));
        } else {
            select_items.push(qname);
            out_fields.push(f.clone());
        }
    }

    let target_schema = Arc::new(ArrowSchema::new_with_metadata(
        out_fields,
        schema.metadata().clone(),
    ));

    let df_ctx = SessionContext::new();
    let mem = MemTable::try_new(schema.clone(), vec![batches])
        .map_err(|e| Status::internal(format!("Masking MemTable failed: {e}")))?;
    df_ctx
        .register_table("__cls_src", Arc::new(mem))
        .map_err(|e| Status::internal(format!("Masking register_table failed: {e}")))?;

    let sql = format!("SELECT {} FROM __cls_src", select_items.join(", "));
    let df = df_ctx
        .sql(&sql)
        .await
        .map_err(|e| Status::internal(format!("Masking SQL planning failed: {e}")))?;
    let masked_raw = df
        .collect()
        .await
        .map_err(|e| Status::internal(format!("Masking SQL execution failed: {e}")))?;

    let mut out_batches = Vec::with_capacity(masked_raw.len());
    for b in masked_raw {
        if b.num_rows() == 0 {
            continue;
        }
        // Align exact output Arrow types/metadata with target_schema.
        let mut cols = Vec::with_capacity(target_schema.fields().len());
        for (i, tf) in target_schema.fields().iter().enumerate() {
            let col = b.column(i);
            if col.data_type() == tf.data_type() {
                cols.push(col.clone());
            } else {
                let casted = arrow_cast::cast(col, tf.data_type())
                    .map_err(|e| Status::internal(format!("Mask output cast failed: {e}")))?;
                cols.push(casted);
            }
        }
        let rb = RecordBatch::try_new(target_schema.clone(), cols)
            .map_err(|e| Status::internal(format!("Masked batch construct failed: {e}")))?;
        out_batches.push(rb);
    }

    Ok((target_schema, out_batches))
}

// ============================================================================
// AST Column Reference Inspection (Predicate Side-Channel Prevention)
// ============================================================================

fn collect_expr_column_refs(expr: &Expr, out: &mut Vec<String>) {
    match expr {
        Expr::Identifier(id) => out.push(id.value.clone()),
        Expr::CompoundIdentifier(ids) => {
            if let Some(last) = ids.last() {
                out.push(last.value.clone());
            }
        }
        Expr::Nested(inner)
        | Expr::UnaryOp { expr: inner, .. }
        | Expr::IsNull(inner)
        | Expr::IsNotNull(inner)
        | Expr::IsTrue(inner)
        | Expr::IsFalse(inner)
        | Expr::IsNotTrue(inner)
        | Expr::IsNotFalse(inner)
        | Expr::Cast { expr: inner, .. } => collect_expr_column_refs(inner, out),
        Expr::BinaryOp { left, right, .. } => {
            collect_expr_column_refs(left, out);
            collect_expr_column_refs(right, out);
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            collect_expr_column_refs(expr, out);
            collect_expr_column_refs(low, out);
            collect_expr_column_refs(high, out);
        }
        Expr::InList { expr, list, .. } => {
            collect_expr_column_refs(expr, out);
            for item in list {
                collect_expr_column_refs(item, out);
            }
        }
        Expr::Like { expr, pattern, .. } | Expr::ILike { expr, pattern, .. } => {
            collect_expr_column_refs(expr, out);
            collect_expr_column_refs(pattern, out);
        }
        Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            if let Some(op) = operand {
                collect_expr_column_refs(op, out);
            }
            for cw in conditions {
                collect_expr_column_refs(&cw.condition, out);
                collect_expr_column_refs(&cw.result, out);
            }
            if let Some(el) = else_result {
                collect_expr_column_refs(el, out);
            }
        }
        Expr::Function(f) => {
            if let FunctionArguments::List(arg_list) = &f.args {
                for arg in &arg_list.args {
                    if let datafusion::sql::sqlparser::ast::FunctionArg::Unnamed(
                        datafusion::sql::sqlparser::ast::FunctionArgExpr::Expr(e),
                    ) = arg
                    {
                        collect_expr_column_refs(e, out);
                    }
                }
            }
        }
        Expr::Subquery(q) => collect_query_column_refs(q, out),
        Expr::InSubquery { expr, subquery, .. } => {
            collect_expr_column_refs(expr, out);
            collect_query_column_refs(subquery, out);
        }
        Expr::Exists { subquery, .. } => collect_query_column_refs(subquery, out),
        _ => {}
    }
}

fn collect_set_expr_column_refs(body: &SetExpr, out: &mut Vec<String>) {
    match body {
        SetExpr::Select(sel) => {
            for item in &sel.projection {
                match item {
                    SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                        collect_expr_column_refs(e, out);
                    }
                    _ => {}
                }
            }
            if let Some(w) = &sel.selection {
                collect_expr_column_refs(w, out);
            }
            if let datafusion::sql::sqlparser::ast::GroupByExpr::Expressions(exprs, _) =
                &sel.group_by
            {
                for e in exprs {
                    collect_expr_column_refs(e, out);
                }
            }
            if let Some(h) = &sel.having {
                collect_expr_column_refs(h, out);
            }
            for twj in &sel.from {
                if let TableFactor::Derived { subquery, .. } = &twj.relation {
                    collect_query_column_refs(subquery, out);
                }
                for j in &twj.joins {
                    if let TableFactor::Derived { subquery, .. } = &j.relation {
                        collect_query_column_refs(subquery, out);
                    }
                    match &j.join_operator {
                        datafusion::sql::sqlparser::ast::JoinOperator::Inner(c)
                        | datafusion::sql::sqlparser::ast::JoinOperator::LeftOuter(c)
                        | datafusion::sql::sqlparser::ast::JoinOperator::RightOuter(c)
                        | datafusion::sql::sqlparser::ast::JoinOperator::FullOuter(c) => {
                            if let datafusion::sql::sqlparser::ast::JoinConstraint::On(e) = c {
                                collect_expr_column_refs(e, out);
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
        SetExpr::SetOperation { left, right, .. } => {
            collect_set_expr_column_refs(left, out);
            collect_set_expr_column_refs(right, out);
        }
        SetExpr::Query(q) => collect_query_column_refs(q, out),
        _ => {}
    }
}

pub fn collect_query_column_refs(query: &datafusion::sql::sqlparser::ast::Query, out: &mut Vec<String>) {
    if let Some(with) = &query.with {
        for cte in &with.cte_tables {
            collect_query_column_refs(&cte.query, out);
        }
    }
    collect_set_expr_column_refs(&query.body, out);
    if let Some(ob) = &query.order_by {
        if let datafusion::sql::sqlparser::ast::OrderByKind::Expressions(exprs) = &ob.kind {
            for oe in exprs {
                collect_expr_column_refs(&oe.expr, out);
            }
        }
    }
}

/// Check a SQL filter predicate string (used in `CreateReadSession` / `ReadChanges`)
/// for references to any denied columns.
pub fn reject_denied_columns_in_filter(
    filter_sql: &str,
    eff: &EffectiveColumnPolicy,
    principal: &str,
) -> Result<(), Status> {
    let trimmed = filter_sql.trim();
    if trimmed.is_empty() || eff.denied_column_names.is_empty() {
        return Ok(());
    }
    let expr = parse_single_expr(trimmed)
        .map_err(|e| Status::invalid_argument(format!("Invalid SQL filter '{trimmed}': {e}")))?;
    let mut refs = Vec::new();
    collect_expr_column_refs(&expr, &mut refs);
    for col in refs {
        if eff.is_column_denied(&col) {
            return Err(Status::permission_denied(format!(
                "Column '{col}' referenced in filter is not accessible to principal '{principal}'"
            )));
        }
    }
    Ok(())
}

/// Check a full SQL `SELECT` statement for any explicit reference to a denied column.
pub fn reject_denied_columns_in_query(
    stmt: &Statement,
    denied_cols: &HashSet<String>,
    principal: &str,
) -> Result<(), Status> {
    if denied_cols.is_empty() {
        return Ok(());
    }
    let denied_lower: HashSet<String> = denied_cols.iter().map(|s| s.to_ascii_lowercase()).collect();
    if let Statement::Query(q) = stmt {
        let mut refs = Vec::new();
        collect_query_column_refs(q, &mut refs);
        for col in refs {
            if denied_cols.contains(&col) || denied_lower.contains(&col.to_ascii_lowercase()) {
                return Err(Status::permission_denied(format!(
                    "Column '{col}' is not accessible to principal '{principal}'"
                )));
            }
        }
    }
    Ok(())
}

// ============================================================================
// Unit Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use iceberg::spec::{NestedField, PrimitiveType, Type};

    fn sample_schema() -> IcebergSchema {
        IcebergSchema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::optional(2, "name", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::optional(3, "email", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::optional(4, "ssn", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .unwrap()
    }

    fn analyst_ctx() -> CallerClsContext {
        CallerClsContext {
            principal: "arn:aws:iam::RGW0001:user/analyst".to_string(),
            account_id: "RGW0001".to_string(),
            user_id: "analyst".to_string(),
            tenant: String::new(),
            is_root: false,
            is_admin: false,
            has_account: true,
            owner_account_id: "RGW0001".to_string(),
        }
    }

    fn root_ctx() -> CallerClsContext {
        CallerClsContext {
            principal: "arn:aws:iam::RGW0001:root".to_string(),
            account_id: "RGW0001".to_string(),
            user_id: "root".to_string(),
            tenant: String::new(),
            is_root: true,
            is_admin: false,
            has_account: true,
            owner_account_id: "RGW0001".to_string(),
        }
    }

    #[test]
    fn test_principal_matching_variants() {
        let ctx = analyst_ctx();
        assert!(principal_matches("*", &ctx));
        assert!(principal_matches("PUBLIC", &ctx));
        assert!(principal_matches("public", &ctx));
        assert!(principal_matches("arn:aws:iam::RGW0001:user/analyst", &ctx));
        assert!(principal_matches("arn:aws:iam::RGW0001:user/ana*", &ctx));
        assert!(principal_matches("arn:aws:iam::RGW0001:root", &ctx));
        assert!(principal_matches("arn:aws:iam::RGW0001:*", &ctx));
        assert!(!principal_matches("arn:aws:iam::RGW0001:user/other", &ctx));
        assert!(!principal_matches("arn:aws:iam::RGW9999:root", &ctx));
    }

    #[test]
    fn test_allowlist_denylist_and_field_id_rename_immunity() {
        let mut pol = TableClsPolicy::default();
        pol.apply_grant_or_deny(
            "arn:aws:iam::RGW0001:user/analyst",
            GrantEffect::Allow,
            false,
            &[1, 2, 4],
        );
        pol.apply_grant_or_deny("PUBLIC", GrantEffect::Deny, false, &[4]);

        // Analyst gets {1, 2} (4 explicitly denied even though granted!).
        let eff = resolve_effective_cls(&analyst_ctx(), &sample_schema(), &pol, &[]).unwrap();
        assert_eq!(eff.allowed_column_names, vec!["id", "name"]);
        assert!(eff.is_column_denied("ssn"));
        assert!(eff.is_column_denied("email"));
        assert!(eff.is_restricted_for_vending);

        // Root sees all columns and is unrestricted for vending.
        let eff_root = resolve_effective_cls(&root_ctx(), &sample_schema(), &pol, &[]).unwrap();
        assert_eq!(eff_root.allowed_column_names, vec!["id", "name", "email", "ssn"]);
        assert!(!eff_root.is_restricted_for_vending);

        // Ungranted user gets empty set under allowlist mode (fail-closed!).
        let mut stranger = analyst_ctx();
        stranger.principal = "arn:aws:iam::RGW0001:user/stranger".to_string();
        stranger.user_id = "stranger".to_string();
        let eff_s = resolve_effective_cls(&stranger, &sample_schema(), &pol, &[]).unwrap();
        assert!(eff_s.allowed_column_names.is_empty());
        assert!(eff_s.is_restricted_for_vending);

        // Rename `ssn` (field_id=4) -> `tax_id`: field_id=4 MUST STILL be denied!
        let renamed_schema = IcebergSchema::builder()
            .with_schema_id(1)
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::optional(2, "name", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::optional(3, "email", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::optional(4, "tax_id", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .unwrap();
        let eff_renamed =
            resolve_effective_cls(&analyst_ctx(), &renamed_schema, &pol, &[]).unwrap();
        assert_eq!(eff_renamed.allowed_column_names, vec!["id", "name"]);
        assert!(eff_renamed.is_column_denied("tax_id"));
    }

    #[test]
    fn test_revoke_expands_all_columns() {
        let mut pol = TableClsPolicy::default();
        pol.apply_grant_or_deny("arn:aws:iam::RGW0001:user/analyst", GrantEffect::Allow, true, &[]);
        pol.apply_revoke(
            "arn:aws:iam::RGW0001:user/analyst",
            Some(GrantEffect::Allow),
            false,
            &[4],
            &[1, 2, 3, 4],
        );
        let eff = resolve_effective_cls(&analyst_ctx(), &sample_schema(), &pol, &[]).unwrap();
        assert_eq!(eff.allowed_column_names, vec!["id", "name", "email"]);
        assert!(eff.is_column_denied("ssn"));
    }

    #[tokio::test]
    async fn test_masking_policy_validation_and_execution() {
        let body = "CASE WHEN IS_ADMIN() THEN val ELSE CONCAT('***-**-', RIGHT(val, 4)) END";
        validate_masking_policy_expr("val", "STRING", "STRING", body)
            .await
            .expect("valid masking expression");

        // Subquery must be rejected.
        let bad = "(SELECT 'x')";
        assert!(validate_masking_policy_expr("val", "STRING", "STRING", bad)
            .await
            .is_err());

        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("ssn", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(arrow_array::Int64Array::from(vec![1, 2])),
                Arc::new(arrow_array::StringArray::from(vec![
                    Some("123-45-6789"),
                    Some("987-65-4321"),
                ])),
            ],
        )
        .unwrap();

        let mask = ResolvedMask {
            field_id: 4,
            column_name: "ssn".to_string(),
            policy_name: "mask_ssn".to_string(),
            param_name: "val".to_string(),
            return_type: "STRING".to_string(),
            body_expr: body.to_string(),
        };

        // Analyst sees masked SSNs.
        let (_s1, out_a) = apply_column_masks(vec![batch.clone()], schema.clone(), &[mask.clone()], &analyst_ctx())
            .await
            .unwrap();
        let ssn_a = out_a[0]
            .column(1)
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .unwrap();
        assert_eq!(ssn_a.value(0), "***-**-6789");
        assert_eq!(ssn_a.value(1), "***-**-4321");

        // Admin sees unmasked SSNs because IS_ADMIN() = true.
        let (_s2, out_r) = apply_column_masks(vec![batch], schema, &[mask], &root_ctx())
            .await
            .unwrap();
        let ssn_r = out_r[0]
            .column(1)
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .unwrap();
        assert_eq!(ssn_r.value(0), "123-45-6789");
        assert_eq!(ssn_r.value(1), "987-65-4321");
    }

    #[test]
    fn test_filter_and_query_denied_column_rejection() {
        let mut pol = TableClsPolicy::default();
        pol.apply_grant_or_deny("PUBLIC", GrantEffect::Deny, false, &[4]);
        let eff = resolve_effective_cls(&analyst_ctx(), &sample_schema(), &pol, &[]).unwrap();

        assert!(reject_denied_columns_in_filter("id > 10", &eff, "analyst").is_ok());
        assert!(reject_denied_columns_in_filter("ssn = '123-45-6789'", &eff, "analyst").is_err());

        let dialect = GenericDialect {};
        let stmts = Parser::parse_sql(&dialect, "SELECT id FROM ns.t WHERE ssn LIKE '123%'").unwrap();
        assert!(reject_denied_columns_in_query(&stmts[0], &eff.denied_column_names, "analyst").is_err());
    }
}
