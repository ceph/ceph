import { ChangeDetectorRef, Component, OnInit, TemplateRef, Type, ViewChild } from '@angular/core';
import { FormGroupDirective, UntypedFormControl, Validators } from '@angular/forms';
import { ActivatedRoute, Router } from '@angular/router';

import { NgbNav } from '@ng-bootstrap/ng-bootstrap';
import _ from 'lodash';
import { catchError, startWith } from 'rxjs/operators';
import { forkJoin, Observable, of, ReplaySubject, Subscription } from 'rxjs';

import { DashboardNotFoundError } from '~/app/core/error/error';
import { ConfigurationService } from '~/app/shared/api/configuration.service';
import { CrushRuleService } from '~/app/shared/api/crush-rule.service';
import { ErasureCodeProfileService } from '~/app/shared/api/erasure-code-profile.service';
import { PoolService } from '~/app/shared/api/pool.service';
import { CrushNodeSelectionClass } from '~/app/shared/classes/crush.node.selection.class';
import { ConfirmationModalComponent } from '~/app/shared/components/confirmation-modal/confirmation-modal.component';
import { DeleteConfirmationModalComponent } from '~/app/shared/components/delete-confirmation-modal/delete-confirmation-modal.component';
import { SelectOption } from '~/app/shared/components/select/select-option.model';
import { ActionLabelsI18n, URLVerbs } from '~/app/shared/constants/app.constants';
import { Icons } from '~/app/shared/enum/icons.enum';
import { CdForm } from '~/app/shared/forms/cd-form';
import { CdFormGroup } from '~/app/shared/forms/cd-form-group';
import { CdValidators } from '~/app/shared/forms/cd-validators';
import {
  RbdConfigurationEntry,
  RbdConfigurationSourceField
} from '~/app/shared/models/configuration';
import { CrushRule } from '~/app/shared/models/crush-rule';
import { CrushStep } from '~/app/shared/models/crush-step';
import { ErasureCodeProfile } from '~/app/shared/models/erasure-code-profile';
import { FinishedTask } from '~/app/shared/models/finished-task';
import { PoolFormInfo } from '~/app/shared/models/pool-form-info';
import { DimlessBinaryPipe } from '~/app/shared/pipes/dimless-binary.pipe';
import { AuthStorageService } from '~/app/shared/services/auth-storage.service';
import { FormatterService } from '~/app/shared/services/formatter.service';
import { TaskWrapperService } from '~/app/shared/services/task-wrapper.service';
import { CrushRuleFormModalComponent } from '../crush-rule-form-modal/crush-rule-form-modal.component';
import { ErasureCodeProfileFormModalComponent } from '../erasure-code-profile-form/erasure-code-profile-form-modal.component';
import {
  isPoolMigrationFlagEnabled,
  isReleaseAtLeast,
  MIN_POOL_MIGRATION_RELEASE,
  Pool,
  PoolType
} from '../pool';
import { PoolFormData } from './pool-form-data';
import { PoolEditModeResponseModel } from '../../block/mirroring/pool-edit-mode-modal/pool-edit-mode-response.model';
import { RbdMirroringService } from '~/app/shared/api/rbd-mirroring.service';
import { MonitorService } from '~/app/shared/api/monitor.service';
import { ModalCdsService } from '~/app/shared/services/modal-cds.service';
import { Permissions } from '~/app/shared/models/permissions';
import { FROM_STORAGE_CLASS } from './../../rgw/models/rgw-storage-class.model';

interface FormFieldDescription {
  externalFieldName: string;
  formControlName: string;
  attr?: string;
  replaceFn?: Function;
  editable?: boolean;
  resetValue?: any;
}

interface MonitorResponse {
  mon_status?: {
    stretch_mode?: boolean;
  };
}

interface EcpDetailField {
  label: string;
  plugins?: string[];
}

const EXPERIMENTAL_CONFIG = 'enable_experimental_unrecoverable_data_corrupting_features';

@Component({
  selector: 'cd-pool-form',
  templateUrl: './pool-form.component.html',
  styleUrls: ['./pool-form.component.scss'],
  standalone: false
})
export class PoolFormComponent extends CdForm implements OnInit {
  private static readonly DEFAULT_RULE_NAME = 'replicated_rule';
  private static readonly ECP_DETAIL_FIELDS = new Map<string, EcpDetailField>([
    ['plugin', { label: $localize`Plugin` }],
    ['k', { label: $localize`Data chunks (k)` }],
    ['m', { label: $localize`Coding chunks (m)` }],
    ['c', { label: $localize`Durability estimator (c)`, plugins: ['shec'] }],
    ['d', { label: $localize`Helper chunks (d)`, plugins: ['clay'] }],
    ['l', { label: $localize`Locality (l)`, plugins: ['lrc'] }],
    ['crush-failure-domain', { label: $localize`Crush failure domain` }],
    ['crush-num-failure-domains', { label: $localize`Crush num failure domain` }],
    ['crush-osds-per-failure-domain', { label: $localize`Crush osds per failure domain` }],
    ['crush-locality', { label: $localize`Crush locality`, plugins: ['lrc'] }],
    ['scalar_mds', { label: $localize`Scalar mds`, plugins: ['clay'] }],
    ['crush-device-class', { label: $localize`Crush device class` }]
  ]);

  @ViewChild('crushInfoTabs') crushInfoTabs: NgbNav;
  @ViewChild('ecpInfoTabs') ecpInfoTabs: NgbNav;
  @ViewChild(FormGroupDirective)
  formDir: FormGroupDirective;

  isFormSubmitted = false;

  permissions: Permissions;
  form: CdFormGroup;
  ecProfiles: ErasureCodeProfile[];
  selectedEcp: ErasureCodeProfile;
  info: PoolFormInfo;
  routeParamsSubscribe: any;
  editing = false;
  migrating = false;
  migrationPreconditions = {
    experimentalFlag: false,
    minCompatClient: false,
    osdRelease: false,
    poolNotMigrating: true,
    pgNumStable: true
  };
  migrationNotifications = {
    experimentalFlag: {
      title: $localize`Experimental feature not enabled`,
      message: $localize`Pool migration requires the poolmigration experimental flag to be enabled.`
    },
    minCompatClient: {
      title: $localize`Minimum compatible client too low`,
      message: $localize`Pool migration requires require_min_compat_client to be set to umbrella or later. This is irreversible and will reject connections from older clients.`
    },
    osdRelease: {
      title: $localize`OSD release too old`,
      message: $localize`All OSDs must be upgraded to the umbrella release or later before using pool migration. Use the Cluster > Upgrade page to perform a rolling upgrade.`
    },
    poolNotMigrating: {
      title: $localize`Pool already migrating`,
      message: $localize`This pool is already part of an ongoing migration. Wait for it to complete before starting another migration.`
    },
    pgNumStable: {
      title: $localize`PG count is changing`,
      message: $localize`Cannot start migration while the pool pg_num is being adjusted. Wait for the PG change to complete and retry.`
    }
  };
  isReplicated = false;
  isErasure = false;
  blobUnits = ['B', 'KiB', 'MiB', 'GiB', 'TiB'];
  maxBytesUnits = ['KiB', 'MiB', 'GiB', 'TiB'];
  data = new PoolFormData();
  externalPgChange = false;
  current: Record<string, any> = {
    rules: []
  };
  initializeConfigData = new ReplaySubject<{
    initialData: RbdConfigurationEntry[];
    sourceType: RbdConfigurationSourceField;
  }>(1);
  currentConfigurationValues: { [configKey: string]: any } = {};
  action: string;
  resource: string;
  submitAction: string;
  icons = Icons;
  pgAutoscaleModes: string[];
  crushUsage: string[] = undefined; // Will only be set if a rule is used by some pool
  ecpUsage: string[] = undefined; // Will only be set if a rule is used by some pool
  crushRuleMaxSize = 10;
  selectedCrushRule: CrushRule;
  DEFAULT_RATIO = 0.875;
  isApplicationsSelected = true;
  msrCrush: boolean = false;
  isStretchMode: boolean = false;
  private fromStorageClass: boolean = false;
  private previousPath: string = '';

  readonly DEFAULT_REPLICATED_MIN_SIZE = 1;
  readonly DEFAULT_REPLICATED_MAX_SIZE = 3;
  readonly STRETCH_REPLICATED_MIN_SIZE = 2;
  readonly STRETCH_REPLICATED_MAX_SIZE = 4;

  private modalSubscription: Subscription;

  readonly ecOptimizationsDefaultOption = 'osd_pool_default_flag_ec_optimizations';

  @ViewChild('ecOptimizationsDisableTpl', { static: true })
  ecOptimizationsDisableTpl: TemplateRef<any>;

  constructor(
    private dimlessBinaryPipe: DimlessBinaryPipe,
    private route: ActivatedRoute,
    private router: Router,
    private modalService: ModalCdsService,
    public poolService: PoolService,
    private authStorageService: AuthStorageService,
    private formatter: FormatterService,
    private taskWrapper: TaskWrapperService,
    private ecpService: ErasureCodeProfileService,
    private crushRuleService: CrushRuleService,
    public actionLabels: ActionLabelsI18n,
    private rbdMirroringService: RbdMirroringService,
    private monitorService: MonitorService,
    private configurationService: ConfigurationService,
    private cdr: ChangeDetectorRef
  ) {
    super();
    this.editing = this.router.url.startsWith(`/pool/${URLVerbs.EDIT}`);
    this.migrating = this.router.url.startsWith(`/pool/${URLVerbs.MIGRATE}`);
    if (this.migrating) {
      this.action = this.actionLabels.MIGRATE;
    } else if (this.editing) {
      this.action = this.actionLabels.EDIT;
    } else {
      this.action = this.actionLabels.CREATE;
    }
    this.resource = $localize`pool`;
    if (this.migrating) {
      this.submitAction = `${this.action} ${_.upperFirst(this.resource)}`;
    } else {
      this.submitAction = this.editing
        ? this.actionLabels.SAVE_CHANGES
        : `${this.action} ${_.upperFirst(this.resource)}`;
    }
    this.authenticate();
    this.createForm();
    const nav = this.router.currentNavigation();
    this.fromStorageClass = nav?.extras?.state?.['from'] === FROM_STORAGE_CLASS;
    this.previousPath = nav?.extras?.state?.['returnUrl'] || '/pool';
  }

  authenticate() {
    this.permissions = this.authStorageService.getPermissions();
    if (
      !this.permissions?.pool?.read ||
      (!this.permissions?.pool?.update && (this.editing || this.migrating)) ||
      (!this.permissions?.pool?.create && !this.editing && !this.migrating)
    ) {
      throw new DashboardNotFoundError();
    }
  }

  private createForm() {
    const compressionForm = new CdFormGroup({
      mode: new UntypedFormControl('none'),
      algorithm: new UntypedFormControl(''),
      minBlobSize: new UntypedFormControl('', {
        updateOn: 'change',
        validators: [Validators.min(0)]
      }),
      minBlobSizeUnit: new UntypedFormControl(this.blobUnits[0], {
        updateOn: 'change'
      }),
      maxBlobSize: new UntypedFormControl('', {
        updateOn: 'change',
        validators: [Validators.min(0)]
      }),
      maxBlobSizeUnit: new UntypedFormControl(this.blobUnits[2], {
        updateOn: 'change'
      }),
      ratio: new UntypedFormControl(this.DEFAULT_RATIO, {
        updateOn: 'blur'
      })
    });

    this.form = new CdFormGroup(
      {
        name: new UntypedFormControl('', {
          validators: [
            Validators.pattern(/^[.A-Za-z0-9_/-]+$/),
            Validators.required,
            CdValidators.custom('rbdPool', () => {
              return (
                this.form &&
                this.form.getValue('name').includes('/') &&
                this.data &&
                this.data.applications.selected.indexOf('rbd') !== -1
              );
            })
          ]
        }),
        poolType: new UntypedFormControl(PoolType.REPLICATED, {
          validators: [Validators.required]
        }),
        crushRule: new UntypedFormControl(null, {
          validators: [
            CdValidators.custom(
              'tooFewOsds',
              (rule: any) => this.info && rule && this.info.osd_count < 1
            ),
            CdValidators.custom(
              'required',
              (rule: CrushRule) =>
                this.isReplicated && this.info?.crush_rules_replicated?.length > 0 && !rule
            )
          ]
        }),
        size: new UntypedFormControl(''),
        erasureProfile: new UntypedFormControl(null),
        pgNum: new UntypedFormControl('', {
          validators: [Validators.required]
        }),
        pgAutoscaleMode: new UntypedFormControl(null),
        ecOptimizations: new UntypedFormControl(false),
        compression: compressionForm,
        max_bytes: new UntypedFormControl(0, [Validators.min(0)]),
        maxBytesUnit: new UntypedFormControl(this.maxBytesUnits[2]),
        max_objects: new UntypedFormControl(0, [Validators.min(0)]),
        rbdMirroring: new UntypedFormControl(false)
      },
      [CdValidators.custom('form', (): null => null)]
    );
  }

  ngOnInit() {
    if (this.permissions?.monitor?.read) {
      this.monitorService.getMonitor().subscribe((data: MonitorResponse) => {
        this.isStretchMode = data?.mon_status?.stretch_mode || false;
        if (this.isStretchMode) {
          this.applyStretchModeRestrictions();
        }
        this.replicatedRuleChange();
      });
    }
    this.poolService.getInfo().subscribe((info: PoolFormInfo) => {
      this.initInfo(info);
      if (this.editing) {
        this.initEditMode();
      } else if (this.migrating) {
        this.initMigrateMode();
      } else {
        this.setAvailableApps();
        this.loadingReady();
      }
      this.listenToChanges();
      this.setComplexValidators();
      if (!this.editing && !this.migrating) {
        this.poolTypeChange(PoolType.REPLICATED);
      }
    });
    if (!this.migrating) {
      this.loadingReady();
    }
  }

  private initInfo(info: PoolFormInfo) {
    this.pgAutoscaleModes = info.pg_autoscale_modes;
    this.form.silentSet('pgAutoscaleMode', info.pg_autoscale_default_mode);
    this.form.silentSet('algorithm', info.bluestore_compression_algorithm);
    this.info = info;
    if (info.ec_optimizations_default && !this.editing) {
      this.form.silentSet('ecOptimizations', true);
    }
    this.initEcp(info.erasure_code_profiles);
    if (this.migrating) {
      this.checkClusterPreconditions();
    }
  }

  private initEcp(ecProfiles: ErasureCodeProfile[], selectedName?: string) {
    this.ecProfiles = [...ecProfiles];
    this.setListControlStatus('erasureProfile', ecProfiles, selectedName);
    this.erasureProfileChange(selectedName);
  }

  /**
   * Used to update the crush rule or erasure code profile listings.
   *
   * If only one rule or profile exists it will be selected.
   * If nothing exists null will be selected.
   * If more than one rule or profile exists the listing will be enabled,
   * otherwise disabled.
   */
  private setListControlStatus(controlName: string, arr: any[], selectedName?: string) {
    const control = this.form.get(controlName);
    const value = control.value;

    if (controlName === 'erasureProfile') {
      if (selectedName && arr.some((profile) => profile.name === selectedName)) {
        control.setValue(selectedName);
      } else if (arr.length === 1 && (!value || !_.isEqual(value, arr[0]))) {
        control.setValue(arr[0].name);
      } else if (arr.length === 0 && value) {
        control.setValue(null);
      }
    } else {
      const selectedRule = this.validateCrushRule(value, arr);
      if (arr.length > 0 && selectedRule) {
        control.setValue(selectedRule);
        this.replicatedRuleChange();
      } else if (arr.length === 0 && value) {
        control.setValue(null);
      }
    }

    arr.length <= 1 ? control.disable() : control.enable();
  }

  private validateCrushRule(
    value: string | { rule_name?: string; name?: string } | null,
    arr: CrushRule[]
  ): string | undefined {
    type CrushRuleWithOptionalName = CrushRule & { name?: string };
    const selectedName = typeof value === 'string' ? value : value?.rule_name || value?.name;
    const isSelected =
      selectedName &&
      arr.some(
        (rule: CrushRuleWithOptionalName) =>
          rule.rule_name === selectedName || rule.name === selectedName
      );
    if (isSelected) {
      return undefined;
    }
    const defaultRule =
      arr.find((rule: CrushRule) => rule.rule_name === PoolFormComponent.DEFAULT_RULE_NAME) ||
      arr[0];
    return defaultRule?.rule_name;
  }

  private initEditMode() {
    this.disableForEdit();
    this.routeParamsSubscribe = this.route.params.subscribe((param: { name: string }) =>
      this.poolService.get(param.name).subscribe((pool: Pool) => {
        this.data.pool = pool;
        this.initEditFormData(pool);
        this.loadingReady();
      })
    );
  }

  private initMigrateMode() {
    this.routeParamsSubscribe = this.route.params.subscribe((param: { name: string }) =>
      forkJoin([
        this.poolService.get(param.name),
        this.configurationService.get(EXPERIMENTAL_CONFIG).pipe(catchError(() => of(null)))
      ]).subscribe(([pool, experimentalConfig]: [Pool, any]) => {
        this.data.pool = pool;
        this.initMigrateFormData(pool);
        this.checkExperimentalFlag(experimentalConfig);
        this.loadingReady();
      })
    );
  }

  private initMigrateFormData(pool: Pool) {
    this.poolTypeChange(pool.type);
    const rules = this.info.crush_rules_replicated.concat(this.info.crush_rules_erasure);
    const dataMap: Record<string, any> = {
      name: pool.pool_name,
      poolType: pool.type,
      crushRule: rules.find((rule: CrushRule) => rule.rule_name === pool.crush_rule)?.rule_name,
      size: pool.size,
      erasureProfile: this.ecProfiles.find((ecp) => ecp.name === pool.erasure_code_profile)?.name,
      pgAutoscaleMode: pool.pg_autoscale_mode,
      pgNum: pool.pg_num,
      ecOverwrites: pool.flags_names?.includes('ec_overwrites'),
      mode: pool.options?.compression_mode,
      algorithm: pool.options?.compression_algorithm,
      ratio: pool.options?.compression_required_ratio
    };
    Object.keys(dataMap).forEach((controlName: string) => {
      const value = dataMap[controlName];
      if (!_.isUndefined(value) && value !== '' && value !== null) {
        this.form.silentSet(controlName, value);
      }
    });

    this.selectedEcp = this.ecProfiles.find(
      (ecp: ErasureCodeProfile) => ecp.name === pool.erasure_code_profile
    );
    this.selectedCrushRule = rules.find((rule: CrushRule) => rule.rule_name === pool.crush_rule);
    if (this.selectedEcp) this.ecpIsUsedBy(this.selectedEcp?.name);
    if (this.selectedCrushRule) this.crushRuleIsUsedBy(this.selectedCrushRule?.rule_name);
    this.data.pgs = this.form.getValue('pgNum');

    this.data.applications.selected = pool.application_metadata || [];
    this.setAvailableApps(this.data.applications.default.concat(pool.application_metadata || []));

    this.form.get('name').disable();

    this.checkPoolMigrationState(pool);
  }

  private checkPoolMigrationState(pool: Pool) {
    const pgStable =
      pool.pg_num === pool.pg_num_target && pool.pg_placement_num === pool.pg_placement_num_target;
    this.migrationPreconditions.pgNumStable = pgStable;

    const isMigrating = pool.migration_src != null || pool.migration_target != null;
    this.migrationPreconditions.poolNotMigrating = !isMigrating;
  }

  private checkExperimentalFlag(config: any) {
    const globalVal = config ? this.configurationService.getValue(config, 'global') : null;
    this.migrationPreconditions.experimentalFlag = isPoolMigrationFlagEnabled(globalVal);
  }

  private checkClusterPreconditions() {
    if (!this.info) return;
    const requireMinCompatClient = this.info.require_min_compat_client || '';
    this.migrationPreconditions.minCompatClient = isReleaseAtLeast(
      requireMinCompatClient,
      MIN_POOL_MIGRATION_RELEASE
    );

    const requireOsdRelease = this.info.require_osd_release || '';
    this.migrationPreconditions.osdRelease = isReleaseAtLeast(
      requireOsdRelease,
      MIN_POOL_MIGRATION_RELEASE
    );
  }

  get migrationPreconditionsMet(): boolean {
    return (
      this.migrationPreconditions.experimentalFlag &&
      this.migrationPreconditions.minCompatClient &&
      this.migrationPreconditions.osdRelease &&
      this.migrationPreconditions.poolNotMigrating &&
      this.migrationPreconditions.pgNumStable
    );
  }

  private disableForEdit() {
    ['poolType', 'crushRule', 'size', 'erasureProfile'].forEach((controlName) =>
      this.form.get(controlName).disable()
    );
  }

  private initEditFormData(pool: Pool) {
    this.initializeConfigData.next({
      initialData: pool.configuration,
      sourceType: RbdConfigurationSourceField.pool
    });
    const maxBytesConverted = this.dimlessBinaryPipe.transform(pool.quota_max_bytes).split(' ');
    const minBlobSizeConverted = this.dimlessBinaryPipe
      .transform(pool.options.compression_min_blob_size)
      .split(' ');
    const maxBlobSizeConverted = this.dimlessBinaryPipe
      .transform(pool.options.compression_max_blob_size)
      .split(' ');
    this.poolTypeChange(pool.type);
    const rules = this.info.crush_rules_replicated.concat(this.info.crush_rules_erasure);
    const dataMap = {
      name: pool.pool_name,
      poolType: pool.type,
      crushRule: rules.find((rule: CrushRule) => rule.rule_name === pool.crush_rule)?.rule_name,
      size: pool.size,
      erasureProfile: this.ecProfiles.find((ecp) => ecp.name === pool.erasure_code_profile)?.name,
      pgAutoscaleMode: pool.pg_autoscale_mode,
      pgNum: pool.pg_num,
      ecOptimizations: pool.flags_names.includes('ec_optimizations'),
      mode: pool.options.compression_mode,
      algorithm: pool.options.compression_algorithm,
      minBlobSize: minBlobSizeConverted[0],
      minBlobSizeUnit: minBlobSizeConverted[1],
      maxBlobSize: maxBlobSizeConverted[0],
      maxBlobSizeUnit: maxBlobSizeConverted[1],
      ratio: pool.options.compression_required_ratio,
      max_bytes: maxBytesConverted[0],
      maxBytesUnit: maxBytesConverted[1],
      max_objects: pool.quota_max_objects
    };
    Object.keys(dataMap).forEach((controlName: string) => {
      const value = dataMap[controlName];
      if (!_.isUndefined(value) && value !== '') {
        this.form.silentSet(controlName, value);
      }
    });

    // Set selected objects for info displays
    this.selectedEcp = this.ecProfiles.find(
      (ecp: ErasureCodeProfile) => ecp.name === pool.erasure_code_profile
    );
    this.selectedCrushRule = rules.find((rule: CrushRule) => rule.rule_name === pool.crush_rule);

    // Trigger erasureProfile change handlers to set usage info
    if (this.selectedEcp) this.ecpIsUsedBy(this.selectedEcp?.name);
    if (this.selectedCrushRule) this.crushRuleIsUsedBy(this.selectedCrushRule?.rule_name);

    this.data.pgs = this.form.getValue('pgNum');
    this.data.applications.selected = pool.application_metadata;
    this.setAvailableApps(this.data.applications.default.concat(pool.application_metadata));
    if (this.permissions?.rbdMirroring?.read) {
      this.rbdMirroringService
        .getPool(pool.pool_name)
        .subscribe((resp: PoolEditModeResponseModel) => {
          this.form.get('rbdMirroring').setValue(resp.mirror_mode === 'pool');
        });
    }
  }

  private setAvailableApps(apps: string[] = this.data.applications.default) {
    type SelectOptionWithContent = SelectOption & { content?: string };
    const selectedApps = this.data.applications.selected || [];
    this.data.applications.available = _.uniq(apps.sort()).map((x: string) => {
      const option: SelectOptionWithContent = new SelectOption(
        selectedApps.includes(x),
        x,
        this.data.APP_LABELS?.[x] || x
      );
      option.content = this.data.APP_LABELS?.[x] || x;
      return option;
    });
  }

  private listenToChanges() {
    this.listenToChangesDuringAddEdit();
    if (!this.editing) {
      this.listenToChangesDuringAdd();
    }
  }

  private listenToChangesDuringAddEdit() {
    this.form.get('pgNum').valueChanges.subscribe((pgs) => {
      const change = pgs - this.data.pgs;
      if (Math.abs(change) !== 1 || pgs === 2) {
        this.data.pgs = pgs;
        return;
      }
      this.doPgPowerJump(change as 1 | -1);
    });
  }

  private doPgPowerJump(jump: 1 | -1) {
    const power = this.calculatePgPower() + jump;
    this.setPgs(jump === -1 ? Math.round(power) : Math.floor(power));
  }

  private calculatePgPower(pgs = this.form.getValue('pgNum')): number {
    return Math.log(pgs) / Math.log(2);
  }

  private setPgs(power: number) {
    const pgs = Math.pow(2, power < 0 ? 0 : power); // Set size the nearest accurate size.
    this.data.pgs = pgs;
    this.form.silentSet('pgNum', pgs);
  }

  private listenToChangesDuringAdd() {
    this.form.get('poolType').valueChanges.subscribe((poolType) => {
      this.poolTypeChange(poolType);
    });
    this.form.get('crushRule').valueChanges.subscribe((rule) => {
      // The crush rule can only be changed if type 'replicated' is set.
      if (!rule) {
        return;
      }
      this.data.crushInfo = false;

      rule = (this.current.rules || []).find(
        (r: CrushRule & { name?: string }) => r.rule_name === rule || r.name === rule
      );
      this.selectedCrushRule = rule;
      this.setCorrectMaxSize(rule);
      this.crushRuleIsUsedBy(this.selectedCrushRule?.rule_name);
      this.replicatedRuleChange();
      this.pgCalc();
    });
    this.form.get('size').valueChanges.subscribe(() => {
      // The size can only be changed if type 'replicated' is set.
      this.pgCalc();
    });

    this.form
      .get('erasureProfile')
      .valueChanges.pipe(startWith(this.form.getValue('erasureProfile')))
      .subscribe((profile) => {
        // The ec profile can only be changed if type 'erasure' is set.
        this.erasureProfileChange(profile);
        this.pgCalc();
      });
    this.form.get('mode').valueChanges.subscribe(() => {
      ['minBlobSize', 'maxBlobSize', 'ratio'].forEach((name) => {
        this.form.get(name).updateValueAndValidity({ emitEvent: false });
      });
    });
    this.form.get('minBlobSize').valueChanges.subscribe(() => {
      this.form.get('maxBlobSize').updateValueAndValidity({ emitEvent: false });
    });
    this.form.get('minBlobSizeUnit').valueChanges.subscribe(() => {
      this.form.get('maxBlobSize').updateValueAndValidity({ emitEvent: false });
    });
    this.form.get('maxBlobSize').valueChanges.subscribe(() => {
      this.form.get('minBlobSize').updateValueAndValidity({ emitEvent: false });
    });
    this.form.get('maxBlobSizeUnit').valueChanges.subscribe(() => {
      this.form.get('minBlobSize').updateValueAndValidity({ emitEvent: false });
    });
  }

  private poolTypeChange(poolType: string) {
    if (poolType === PoolType.REPLICATED) {
      this.setTypeBooleans(true, false);
    } else if (poolType === PoolType.ERASURE) {
      this.setTypeBooleans(false, true);
    } else {
      this.setTypeBooleans(false, false);
    }
    if (!poolType || !this.info) {
      this.current.rules = [];
      return;
    }
    const rules = this.info['crush_rules_' + poolType] || [];
    this.current.rules = rules;
    if (this.editing) {
      return;
    }
    if (this.isReplicated) {
      this.setListControlStatus('crushRule', rules);
    }
    this.replicatedRuleChange();
    if (this.isStretchMode) {
      this.applyStretchModeRestrictions();
    }
    this.pgCalc();
  }

  private applyStretchModeRestrictions() {
    if (!this.editing && this.form.getValue('poolType') === 'erasure') {
      this.form.silentSet('poolType', 'replicated');
      this.poolTypeChange('replicated');
      return;
    }
    if (this.editing) {
      return;
    }
    const sizeControl = this.form.get('size');
    if (this.isStretchMode) {
      if (sizeControl.enabled) {
        sizeControl.disable({ emitEvent: false });
      }
    } else if (sizeControl.disabled) {
      sizeControl.enable({ emitEvent: false });
    }
  }

  private setTypeBooleans(replicated: boolean, erasure: boolean) {
    this.isReplicated = replicated;
    this.isErasure = erasure;
  }

  private replicatedRuleChange() {
    if (!this.isReplicated) {
      return;
    }
    const control = this.form.get('size');
    let size =
      this.form.getValue('size') ||
      (this.isStretchMode ? this.STRETCH_REPLICATED_MAX_SIZE : this.DEFAULT_REPLICATED_MAX_SIZE);
    const min = this.getMinSize();
    const max = this.getMaxSize();
    if (size < min) {
      size = min;
    } else if (size > max) {
      size = max;
    }
    if (size !== control.value) {
      this.form.silentSet('size', size);
    }
  }

  getMinSize(): number {
    if (!this.info || this.info.osd_count < 1) {
      return 0;
    }
    return this.isStretchMode ? this.STRETCH_REPLICATED_MIN_SIZE : this.DEFAULT_REPLICATED_MIN_SIZE;
  }

  getMaxSize(): number {
    if (!this.info || this.info.osd_count < 1) {
      return 0;
    }
    if (this.isStretchMode) return this.STRETCH_REPLICATED_MAX_SIZE;
    const rule = this.selectedCrushRule;
    if (!rule) {
      return Math.min(this.info.osd_count, this.DEFAULT_REPLICATED_MAX_SIZE);
    }
    return rule.usable_size;
  }

  private pgCalc() {
    const poolType = this.form.getValue('poolType');
    if (!this.info || this.form.get('pgNum').dirty || !poolType) {
      return;
    }
    const pgMax = this.info.osd_count * 100;
    const pgs = this.isReplicated ? this.replicatedPgCalc(pgMax) : this.erasurePgCalc(pgMax);
    if (!pgs) {
      return;
    }
    const oldValue = this.data.pgs;
    this.alignPgs(pgs);
    const newValue = this.data.pgs;
    if (!this.externalPgChange) {
      this.externalPgChange = oldValue !== newValue;
    }
  }

  private setCorrectMaxSize(rule: CrushRule = this.selectedCrushRule) {
    if (!rule) {
      return;
    }
    const domains = CrushNodeSelectionClass.searchFailureDomains(
      this.info.nodes,
      rule.steps[0].item_name
    );
    const currentDomain = domains[rule.steps[1].type];
    const usable = currentDomain ? currentDomain.length : this.crushRuleMaxSize;
    rule.usable_size = Math.min(usable, this.crushRuleMaxSize);
  }

  private replicatedPgCalc(pgs: number): number {
    const sizeControl = this.form.get('size');
    const size = sizeControl.value;
    return sizeControl.valid && size > 0 ? pgs / size : 0;
  }

  private erasurePgCalc(pgs: number): number {
    const ecpControl = this.form.get('erasureProfile');
    const ecp = this.selectedEcp;
    return (ecpControl.valid || ecpControl.disabled) && ecp ? pgs / (ecp.k + ecp.m) : 0;
  }

  alignPgs(pgs = this.form.getValue('pgNum')) {
    this.setPgs(Math.round(this.calculatePgPower(pgs < 1 ? 1 : pgs)));
  }

  private setComplexValidators() {
    if (this.editing) {
      this.form
        .get('name')
        .setValidators([
          this.form.get('name').validator,
          CdValidators.custom(
            'uniqueName',
            (name: string) =>
              this.data.pool &&
              this.info &&
              this.info.pool_names.indexOf(name) !== -1 &&
              this.info.pool_names.indexOf(name) !==
                this.info.pool_names.indexOf(this.data.pool.pool_name)
          )
        ]);
    } else if (this.migrating) {
      // In migrate mode, the name is pre-filled and disabled — no unique-name check needed
    } else {
      CdValidators.validateIf(this.form.get('size'), () => this.isReplicated, [
        CdValidators.number(false),
        CdValidators.custom(
          'max',
          (value: number) => this.form.getValue('size') && this.getMaxSize() < value
        )
      ]);
      this.form
        .get('name')
        .setValidators([
          this.form.get('name').validator,
          CdValidators.custom(
            'uniqueName',
            (name: string) => this.info && this.info.pool_names.indexOf(name) !== -1
          )
        ]);
    }
    this.setCompressionValidators();
  }

  private setCompressionValidators() {
    CdValidators.validateIf(this.form.get('minBlobSize'), () => this.hasCompressionEnabled(), [
      Validators.min(0),
      CdValidators.custom('maximum', (size: string) =>
        this.oddBlobSize(
          size,
          this.form.getValue('minBlobSizeUnit'),
          this.form.getValue('maxBlobSize'),
          this.form.getValue('maxBlobSizeUnit')
        )
      )
    ]);
    CdValidators.validateIf(this.form.get('maxBlobSize'), () => this.hasCompressionEnabled(), [
      Validators.min(0),
      CdValidators.custom('minimum', (size: string) =>
        this.oddBlobSize(
          this.form.getValue('minBlobSize'),
          this.form.getValue('minBlobSizeUnit'),
          size,
          this.form.getValue('maxBlobSizeUnit')
        )
      )
    ]);
    CdValidators.validateIf(this.form.get('ratio'), () => this.hasCompressionEnabled(), [
      Validators.min(0),
      Validators.max(1)
    ]);
  }

  private oddBlobSize(minimum: string, minUnit: string, maximum: string, maxUnit: string) {
    const min = this.formatter.toBytes(minimum + minUnit);
    const max = this.formatter.toBytes(maximum + maxUnit);
    return Boolean(min && max && min >= max);
  }

  hasCompressionEnabled() {
    return this.form.getValue('mode') && this.form.get('mode').value.toLowerCase() !== 'none';
  }

  describeCrushStep(step: CrushStep) {
    return [
      step.op.replace('_', ' '),
      step.item_name || '',
      step.type ? step.num + ' type ' + step.type : ''
    ].join(' ');
  }

  get ecOptimizationsSetByCluster(): boolean {
    return (
      !!this.info?.ec_optimizations_default && !this.editing && this.ecProfileSupportsOptimizations
    );
  }

  get poolHasEcOptimizations(): boolean {
    return this.editing && !!this.data.pool?.flags_names?.includes('ec_optimizations');
  }

  get ecProfileSupportsOptimizations(): boolean {
    const plugin = this.selectedEcp?.plugin;
    if (!plugin || plugin === 'isa') {
      return true;
    }
    const technique = this.selectedEcp.technique;
    return plugin === 'jerasure' && (!technique || technique === 'reed_sol_van');
  }

  get ecOptimizationsUnsupported(): boolean {
    return !this.poolHasEcOptimizations && !this.ecProfileSupportsOptimizations;
  }

  get ecOptimizationsLocked(): boolean {
    return (
      this.ecOptimizationsSetByCluster ||
      this.poolHasEcOptimizations ||
      this.ecOptimizationsUnsupported
    );
  }

  get ecOptimizationsHelperText(): string {
    if (this.poolHasEcOptimizations) {
      return $localize`On for this pool. It can't be turned off.`;
    }
    if (this.ecOptimizationsUnsupported) {
      return $localize`Not available for this erasure code profile. Needs an ISA or Jerasure profile.`;
    }
    if (this.editing) {
      const text = $localize`Improves performance and saves space. Needs an ISA or Jerasure profile. Can't be turned off later. Existing pools gain less than new ones.`;
      return this.info?.ec_optimizations_default
        ? `${text} ${$localize`The cluster default only applies to new pools.`}`
        : text;
    }
    if (!this.ecOptimizationsSetByCluster) {
      return $localize`Improves performance and saves space. Needs an ISA or Jerasure profile. Can't be turned off later.`;
    }
    const reason = $localize`On by default for all new erasure-coded pools in this cluster.`;
    return this.permissions?.configOpt?.update
      ? reason
      : `${reason} ${$localize`Ask an administrator to change this default.`}`;
  }

  private syncEcOptimizationsWithProfile() {
    if (this.editing) {
      return;
    }
    if (!this.ecProfileSupportsOptimizations) {
      this.form.silentSet('ecOptimizations', false);
    } else if (this.info?.ec_optimizations_default) {
      this.form.silentSet('ecOptimizations', true);
    }
  }

  disableEcOptimizationsForCluster() {
    this.modalService.show(ConfirmationModalComponent, {
      titleText: $localize`Turn off EC optimizations globally?`,
      buttonText: $localize`Turn off`,
      bodyTpl: this.ecOptimizationsDisableTpl,
      warning: true,
      onSubmit: () =>
        this.configurationService
          .create({
            name: this.ecOptimizationsDefaultOption,
            value: [{ section: 'global', value: 'false' }],
            force_update: false
          })
          .subscribe(() => {
            this.info.ec_optimizations_default = false;
            this.form.get('ecOptimizations').setValue(false);
            this.modalService.dismissAll();
          })
    });
  }

  get ecOptimizationsEnabled(): boolean {
    return !!this.info?.ec_optimizations_default || !!this.form.getValue('ecOptimizations');
  }

  addErasureCodeProfile() {
    this.hideOpenTooltips();
    const modalRef = this.modalService.show(ErasureCodeProfileFormModalComponent);
    modalRef.fastEc = this.ecOptimizationsEnabled;
    modalRef.submitAction.subscribe((profile: ErasureCodeProfile) => this.reloadECPs(profile));
  }

  private addModal(modalComponent: Type<any>, reload: (item: any) => void) {
    this.hideOpenTooltips();
    const modalRef = this.modalService.show(modalComponent);
    modalRef.submitAction.subscribe((item: any) => {
      reload(item);
    });
  }

  private hideOpenTooltips() {
    this.data.crushInfo = false;
    this.data.erasureInfo = false;
  }

  private reloadECPs(profileOrName?: ErasureCodeProfile | string) {
    const profileName = typeof profileOrName === 'string' ? profileOrName : profileOrName?.name;
    const createdProfile = typeof profileOrName === 'object' ? profileOrName : undefined;

    if (createdProfile) {
      this.applyCreatedEcp(createdProfile);
    }

    this.reloadList({
      newItemName: profileName,
      getInfo: () => this.ecpService.list(),
      initInfo: (profiles: ErasureCodeProfile[]) => {
        if (createdProfile && !profiles.some((profile) => profile.name === createdProfile.name)) {
          profiles = [...profiles, createdProfile];
        }
        this.initEcp(profiles, profileName);
      },
      findNewItem: () =>
        this.ecProfiles.find((profile: ErasureCodeProfile) => profile.name === profileName) ||
        createdProfile,
      controlName: 'erasureProfile',
      nameAttribute: 'name'
    });
  }

  private applyCreatedEcp(profile: ErasureCodeProfile) {
    let profiles = [...(this.ecProfiles || [])];
    if (!profiles.some((existing) => existing.name === profile.name)) {
      profiles = [...profiles, profile];
    }
    this.ecProfiles = profiles;

    const control = this.form.get('erasureProfile');
    control?.enable({ emitEvent: false });
    control?.setValue(profile.name, { emitEvent: true });
    this.erasureProfileChange(profile.name);
    this.cdr.detectChanges();
  }

  private reloadList({
    newItemName,
    getInfo,
    initInfo,
    findNewItem,
    controlName,
    nameAttribute,
    afterSelect
  }: {
    newItemName: string;
    getInfo: () => Observable<any>;
    initInfo: (items: any) => void;
    findNewItem: () => any;
    controlName: string;
    nameAttribute?: string;
    afterSelect?: (value: any) => void;
  }) {
    if (this.modalSubscription) {
      this.modalSubscription.unsubscribe();
    }
    getInfo().subscribe((items: any) => {
      initInfo(items);
      if (!newItemName) {
        this.cdr.detectChanges();
        return;
      }
      const item = findNewItem();
      if (item) {
        const control = this.form.get(controlName);
        const value = nameAttribute ? item[nameAttribute] : item;
        control?.enable({ emitEvent: false });
        control?.setValue(value, { emitEvent: true });
        afterSelect?.(value);
      }
      this.cdr.detectChanges();
    });
  }

  deleteErasureCodeProfile() {
    this.deletionModal({
      value: this.selectedEcp,
      usage: this.ecpUsage,
      dataName: 'erasureInfo',
      getTabs: () => this.ecpInfoTabs,
      tabPosition: 'used-by-pools',
      nameAttribute: 'name',
      itemDescription: $localize`erasure code profile`,
      reloadFn: () => this.reloadECPs(),
      deleteFn: (name) => this.ecpService.delete(name),
      taskName: 'ecp/delete'
    });
  }

  private deletionModal({
    value,
    usage,
    dataName,
    getTabs,
    tabPosition,
    nameAttribute,
    itemDescription,
    reloadFn,
    deleteFn,
    taskName
  }: {
    value: any;
    usage: string[];
    dataName: string;
    getTabs: () => NgbNav;
    tabPosition: string;
    nameAttribute: string;
    itemDescription: string;
    reloadFn: Function;
    deleteFn: (name: string) => Observable<any>;
    taskName: string;
  }) {
    if (!value) {
      return;
    }
    if (usage) {
      const isOpen = (this.data as any)[dataName];
      this.data[dataName] = !isOpen;
      if (!isOpen) {
        setTimeout(() => {
          const tabs = getTabs();
          if (tabs) {
            tabs.select(tabPosition);
          }
        }, 50);
      }
      return;
    }
    const name = value[nameAttribute];
    this.modalService.show(DeleteConfirmationModalComponent, {
      itemDescription,
      itemNames: [name],
      submitActionObservable: () => {
        const deletion = deleteFn(name);
        deletion.subscribe(() => reloadFn());
        return this.taskWrapper.wrapTaskAroundCall({
          task: new FinishedTask(taskName, { name: name }),
          call: deletion
        });
      }
    });
  }

  addCrushRule() {
    this.addModal(CrushRuleFormModalComponent, (item) => this.reloadCrushRules(item.name));
  }

  private reloadCrushRules(ruleName?: string) {
    this.reloadList({
      newItemName: ruleName,
      getInfo: () => this.poolService.getInfo(),
      initInfo: (info) => {
        this.initInfo(info);
        this.poolTypeChange(PoolType.REPLICATED);
      },
      findNewItem: () =>
        this.info.crush_rules_replicated.find((rule) => rule.rule_name === ruleName),
      controlName: 'crushRule',
      nameAttribute: 'rule_name'
    });
  }

  deleteCrushRule() {
    this.deletionModal({
      value: this.selectedCrushRule,
      usage: this.crushUsage,
      dataName: 'crushInfo',
      getTabs: () => this.crushInfoTabs,
      tabPosition: 'used-by-pools',
      nameAttribute: 'rule_name',
      itemDescription: $localize`crush rule`,
      reloadFn: () => this.reloadCrushRules(),
      deleteFn: (name) => this.crushRuleService.delete(name),
      taskName: 'crushRule/delete'
    });
  }

  crushRuleIsUsedBy(ruleName: string) {
    this.crushUsage = ruleName ? this.info.used_rules[ruleName] : undefined;
  }

  ecpIsUsedBy(profileName: string) {
    this.ecpUsage = profileName ? this.info.used_profiles[profileName] : undefined;
  }

  submit() {
    this.isFormSubmitted = true;
    this.cdr.detectChanges();
    if (this.form.invalid) {
      this.form.setErrors({ cdSubmitButton: true });
      return;
    }

    if (this.migrating) {
      if (this.data.applications.selected.length === 0) {
        this.form.setErrors({ cdSubmitButton: true });
        return;
      }
      this.submitMigration();
      return;
    }

    const pool = { pool: this.form.getValue('name') };

    this.assignSharedPoolFields(pool, { autoscaleMode: 'pg_autoscale_mode', rule: 'rule_name' });

    if (this.editing && this.info.is_all_bluestore) {
      this.assignFormField(pool, {
        externalFieldName: 'srcpool',
        formControlName: 'name',
        editable: true,
        replaceFn: () => this.data.pool.pool_name
      });
    }

    this.assignFormFields(pool, [
      {
        externalFieldName: 'quota_max_bytes',
        formControlName: 'max_bytes',
        replaceFn: (value: string) => {
          const unit = this.form.getValue('maxBytesUnit');
          return this.formatter.toBytes(value + unit);
        },
        editable: true,
        resetValue: this.editing ? 0 : undefined
      },
      {
        externalFieldName: 'quota_max_objects',
        formControlName: 'max_objects',
        editable: true,
        resetValue: this.editing ? 0 : undefined
      },
      this.data.applications.selected.includes('rbd')
        ? { externalFieldName: 'rbd_mirroring', formControlName: 'rbdMirroring' }
        : {
            externalFieldName: 'rbd_mirroring',
            formControlName: 'rbdMirroring',
            resetValue: undefined
          }
    ]);

    const apps = this.data.applications.selected;
    if (apps.length > 0 || this.editing) {
      if (apps.includes('rbd')) {
        pool['rbd_mirroring'] = this.form.getValue('rbdMirroring');
      }
      this.isApplicationsSelected = true;
    } else {
      this.isApplicationsSelected = false;
    }

    // Only collect configuration data for replicated pools, as QoS cannot be configured on EC
    // pools. EC data pools inherit their settings from the corresponding replicated metadata pool.
    if (this.isReplicated && !_.isEmpty(this.currentConfigurationValues)) {
      pool['configuration'] = this.currentConfigurationValues;
    }

    if (!this.isApplicationsSelected) {
      this.form.setErrors({ cdSubmitButton: true });
      return;
    }

    this.triggerApiTask(pool);
  }

  /**
   * Retrieves the values for the given form field descriptions and assigns the values to the given
   * object. This method differentiates between `add` and `edit` mode and acts differently on one or
   * the other.
   */
  private assignFormFields(pool: object, formFieldDescription: FormFieldDescription[]): void {
    formFieldDescription.forEach((item) => this.assignFormField(pool, item));
  }

  /**
   * Retrieves the value for the given form field description and assigns the values to the given
   * object. This method differentiates between `add` and `edit` mode and acts differently on one or
   * the other.
   */
  private assignFormField(
    pool: object,
    {
      externalFieldName,
      formControlName,
      attr,
      replaceFn,
      editable,
      resetValue
    }: FormFieldDescription
  ): void {
    if (this.editing && (!editable || this.form.get(formControlName).pristine)) {
      return;
    }
    const value = this.form.getValue(formControlName);
    let apiValue = replaceFn ? replaceFn(value) : attr ? _.get(value, attr) : value;
    if (!value || !apiValue) {
      if (editable && !_.isUndefined(resetValue)) {
        apiValue = resetValue;
      } else {
        return;
      }
    }
    pool[externalFieldName] = apiValue;
  }

  /**
   * Assigns the fields that are shared by the create, edit and migrate requests. The endpoints
   * only differ in the name they use for the autoscale mode and for the CRUSH rule.
   */
  private assignSharedPoolFields(
    target: Record<string, any>,
    names: { autoscaleMode: string; rule: string }
  ): void {
    this.assignFormFields(target, [
      { externalFieldName: 'pool_type', formControlName: 'poolType' },
      {
        externalFieldName: names.autoscaleMode,
        formControlName: 'pgAutoscaleMode',
        editable: true
      },
      {
        externalFieldName: 'pg_num',
        formControlName: 'pgNum',
        replaceFn: (value: number) => (this.form.getValue('pgAutoscaleMode') === 'on' ? 1 : value),
        editable: true
      },
      this.isReplicated
        ? { externalFieldName: 'size', formControlName: 'size' }
        : {
            externalFieldName: 'erasure_code_profile',
            formControlName: 'erasureProfile'
          },
      {
        externalFieldName: names.rule,
        formControlName: 'crushRule',
        replaceFn: (value: string) => (this.isReplicated ? value : undefined)
      }
    ]);

    if (this.info.is_all_bluestore) {
      if (this.isErasure && !this.editing) {
        target['flags'] =
          this.form.getValue('ecOptimizations') && !this.info.ec_optimizations_default
            ? ['ec_overwrites', 'ec_optimizations']
            : ['ec_overwrites'];
      }
      if (
        this.isErasure &&
        this.editing &&
        !this.poolHasEcOptimizations &&
        this.form.getValue('ecOptimizations')
      ) {
        target['flags'] = ['ec_optimizations'];
      }
      this.assignCompressionFields(target);
    }

    const apps = this.data.applications.selected;
    if (apps.length > 0 || this.editing) {
      target['application_metadata'] = apps;
    }
  }

  private assignCompressionFields(target: Record<string, any>): void {
    if (this.form.getValue('mode') !== 'none') {
      this.assignFormFields(target, [
        {
          externalFieldName: 'compression_mode',
          formControlName: 'mode',
          editable: true,
          replaceFn: (value: boolean) => this.hasCompressionEnabled() && value
        },
        {
          externalFieldName: 'compression_algorithm',
          formControlName: 'algorithm',
          editable: true
        },
        {
          externalFieldName: 'compression_min_blob_size',
          formControlName: 'minBlobSize',
          replaceFn: (value: string) => {
            const unit = this.form.getValue('minBlobSizeUnit');
            return this.formatter.toBytes(value + unit);
          },
          editable: true,
          resetValue: 0
        },
        {
          externalFieldName: 'compression_max_blob_size',
          formControlName: 'maxBlobSize',
          replaceFn: (value: string) => {
            const unit = this.form.getValue('maxBlobSizeUnit');
            return this.formatter.toBytes(value + unit);
          },
          editable: true,
          resetValue: 0
        },
        {
          externalFieldName: 'compression_required_ratio',
          formControlName: 'ratio',
          editable: true,
          resetValue: 0
        }
      ]);
    } else if (this.editing) {
      this.assignFormFields(target, [
        {
          externalFieldName: 'compression_mode',
          formControlName: 'mode',
          editable: true,
          replaceFn: () => 'unset' // Is used if no compression is set
        }
      ]);
    }
  }

  private submitMigration() {
    const poolName = this.data.pool.pool_name;
    const params: Record<string, any> = {};

    this.assignSharedPoolFields(params, { autoscaleMode: 'autoscale_mode', rule: 'rule' });
    params['yes_i_really_mean_it'] = true;

    this.taskWrapper
      .wrapTaskAroundCall({
        task: new FinishedTask('pool/migrate', { pool_name: poolName }),
        call: this.poolService.migrate(poolName, params)
      })
      .subscribe({
        error: () => {
          this.form.setErrors({ cdSubmitButton: true });
        },
        complete: () => this.navigateAfterPoolForm()
      });
  }

  private triggerApiTask(pool: Record<string, any>) {
    const poolName = pool.hasOwnProperty('srcpool') ? pool.srcpool : pool.pool;
    this.taskWrapper
      .wrapTaskAroundCall({
        task: new FinishedTask('pool/' + (this.editing ? URLVerbs.EDIT : URLVerbs.CREATE), {
          pool_name: poolName
        }),
        call: this.poolService[this.editing ? URLVerbs.UPDATE : URLVerbs.CREATE](pool)
      })
      .subscribe({
        error: (resp) => {
          if (_.isObject(resp.error) && resp.error.code === '34') {
            this.form.get('pgNum').setErrors({ '34': true });
          }
          this.form.setErrors({ cdSubmitButton: true });
        },
        complete: () => this.navigateAfterPoolForm()
      });
  }

  navigateAfterPoolForm(): void {
    if (this.fromStorageClass) {
      this.router.navigate([this.previousPath]);
    } else {
      this.router.navigate(['/pool']);
    }
  }

  appSelection(events: SelectOption[]) {
    this.data.applications.selected = events.map((e: SelectOption) => e.name);
    this.form.get('name').updateValueAndValidity({ emitEvent: false, onlySelf: true });
  }

  getEcpProfileDetails(): [string, any][] {
    if (!this.selectedEcp) {
      return [];
    }
    const plugin = this.selectedEcp.plugin;
    const details: [string, any][] = [];

    PoolFormComponent.ECP_DETAIL_FIELDS.forEach(({ label, plugins }, key) => {
      if (!this.isEcpDetailFieldEligible(plugins, plugin)) {
        return;
      }
      const value = this.selectedEcp[key];
      if (!this.isEcpDetailValueVisible(key, value)) {
        return;
      }
      details.push([label, value]);
    });

    return details;
  }

  private isEcpDetailFieldEligible(plugins: string[] | undefined, plugin: string): boolean {
    return !plugins || plugins.includes(plugin);
  }

  private isEcpDetailValueVisible(key: string, value: any): boolean {
    if (value === undefined || value === null || value === '') {
      return false;
    }
    if (
      (key === 'crush-num-failure-domains' || key === 'crush-osds-per-failure-domain') &&
      value === 0
    ) {
      return false;
    }
    return true;
  }

  erasureProfileChange(selectedName?: string) {
    if (!this.ecProfiles || this.ecProfiles.length === 0) {
      return;
    }
    const formSelectedName = this.form.get('erasureProfile')?.value;
    const resolvedName = selectedName ?? formSelectedName ?? this.ecProfiles[0]?.name;
    const selectedEcp = this.ecProfiles.find(
      (ecp: ErasureCodeProfile) => ecp.name === resolvedName
    );
    this.ecpIsUsedBy(resolvedName);
    if (resolvedName) {
      this.data.erasureInfo = false;
    }
    if (selectedEcp) {
      this.selectedEcp = selectedEcp;
      this.syncEcOptimizationsWithProfile();
      this.msrCrush =
        (selectedEcp['crush-num-failure-domains'] ?? 0) > 0 ||
        (selectedEcp['crush-osds-per-failure-domain'] ?? 0) > 0;
    } else {
      this.selectedEcp = undefined as any;
      this.msrCrush = false;
    }
  }
}
