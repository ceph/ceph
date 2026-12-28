// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 Cloudwatt <libre.licensing@cloudwatt.com>
 * Copyright (C) 2014 Red Hat <contact@redhat.com>
 *
 * Author: Loic Dachary <loic@dachary.org>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 *
 */
#include <cerrno>
#include <algorithm>
#include <ranges>

#include "include/str_map.h"
#include "common/debug.h"
#include "crush/CrushWrapper.h"
#include "osd/osd_types.h"
#include "include/stringify.h"
#include "erasure-code/ErasureCodePlugin.h"
#include "json_spirit/json_spirit_writer.h"

#include "ErasureCodeLrc.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_osd
#undef dout_prefix
#define dout_prefix _prefix(_dout)

using namespace std;
using namespace ceph;

static ostream& _prefix(std::ostream* _dout)
{
  return *_dout << "ErasureCodeLrc: ";
}

int ErasureCodeLrc::create_rule(const string &name,
                                int num_zones,
                                const string &root,
                                const string &zone_failure_domain,
                                const string &osd_failure_domain,
                                const std::optional<string> &device_class,
                                CrushWrapper &crush,
                                ostream *ss) const
{
  if (num_zones > 1) {
    if (ss)
      *ss << "LRC erasure code does not support stretch (num_zones > 1)";
    return -EINVAL;
  }
  return create_rule(name, crush, ss);
}

int ErasureCodeLrc::create_rule(const string &name,
				   CrushWrapper &crush,
				   ostream *ss) const
{
  if (crush.rule_exists(name)) {
    *ss << "rule " << name << " exists";
    return -EEXIST;
  }
  if (!crush.name_exists(rule_root)) {
    *ss << "root item " << rule_root << " does not exist";
    return -ENOENT;
  }
  int root = crush.get_item_id(rule_root);
  if (rule_device_class.size()) {
    if (!crush.class_exists(rule_device_class)) {
      *ss << "device class " << rule_device_class << " does not exist";
      return -ENOENT;
    }
    int c = crush.get_class_id(rule_device_class);
    if (crush.class_bucket.count(root) == 0 ||
	crush.class_bucket[root].count(c) == 0) {
      *ss << "root item " << rule_root << " has no devices with class "
	  << rule_device_class;
      return -EINVAL;
    }
    root = crush.class_bucket[root][c];
  }

  int rno = 0;
  for (rno = 0; rno < crush.get_max_rules(); rno++) {
    if (!crush.rule_exists(rno))
       break;
  }

  int steps = 4 + rule_steps.size();
  int ret;
  ret = crush.add_rule(rno, steps, pg_pool_t::TYPE_ERASURE);
  ceph_assert(ret == rno);
  int step = 0;

  ret = crush.set_rule_step(rno, step++, CRUSH_RULE_SET_CHOOSELEAF_TRIES, 5, 0);
  ceph_assert(ret == 0);
  ret = crush.set_rule_step(rno, step++, CRUSH_RULE_SET_CHOOSE_TRIES, 100, 0);
  ceph_assert(ret == 0);
  ret = crush.set_rule_step(rno, step++, CRUSH_RULE_TAKE, root, 0);
  ceph_assert(ret == 0);
  // [ [ "choose", "rack", 2 ],
  //   [ "chooseleaf", "host", 5 ] ]
  for (vector<Step>::const_iterator i = rule_steps.begin();
       i != rule_steps.end();
       ++i) {
    int op = i->op == "chooseleaf" ?
      CRUSH_RULE_CHOOSELEAF_INDEP : CRUSH_RULE_CHOOSE_INDEP;
    int type = crush.get_type_id(i->type);
    if (type < 0) {
      *ss << "unknown crush type " << i->type;
      return -EINVAL;
    }
    ret = crush.set_rule_step(rno, step++, op, i->n, type);
    ceph_assert(ret == 0);
  }
  ret = crush.set_rule_step(rno, step++, CRUSH_RULE_EMIT, 0, 0);
  ceph_assert(ret == 0);
  crush.set_rule_name(rno, name);
  return rno;
}

int ErasureCodeLrc::layers_description(const ErasureCodeProfile &profile,
				       json_spirit::mArray *description,
				       ostream *ss) const
{
  if (profile.count("layers") == 0) {
    *ss << "could not find 'layers' in " << profile << std::endl;
    return ERROR_LRC_DESCRIPTION;
  }
  string str = profile.find("layers")->second;
  try {
    json_spirit::mValue json;
    json_spirit::read_or_throw(str, json);

    if (json.type() != json_spirit::array_type) {
      *ss << "layers='" << str
	  << "' must be a JSON array but is of type "
	  << json.type() << " instead" << std::endl;
      return ERROR_LRC_ARRAY;
    }
    *description = json.get_array();
  } catch (json_spirit::Error_position &e) {
    *ss << "failed to parse layers='" << str << "'"
	<< " at line " << e.line_ << ", column " << e.column_
	<< " : " << e.reason_ << std::endl;
    return ERROR_LRC_PARSE_JSON;
  }
  return 0;
}

int ErasureCodeLrc::layers_parse(const string &description_string,
				 json_spirit::mArray description,
				 ostream *ss)
{
  int position = 0;
  for (vector<json_spirit::mValue>::iterator i = description.begin();
       i != description.end();
       ++i, position++) {
    if (i->type() != json_spirit::array_type) {
      stringstream json_string;
      json_spirit::write(*i, json_string);
      *ss << "each element of the array "
	  << description_string << " must be a JSON array but "
	  << json_string.str() << " at position " << position
	  << " is of type " << i->type() << " instead" << std::endl;
      return ERROR_LRC_ARRAY;
    }
    json_spirit::mArray layer_json = i->get_array();
    ErasureCodeProfile profile;
    int index = 0;
    for (vector<json_spirit::mValue>::iterator j = layer_json.begin();
	 j != layer_json.end();
	 ++j, ++index) {
      if (index == 0) {
	if (j->type() != json_spirit::str_type) {
	  stringstream element;
	  json_spirit::write(*j, element);
	  *ss << "the first element of the entry "
	      << element.str() << " (first is zero) "
	      << position << " in " << description_string
	      << " is of type " << (*j).type() << " instead of string" << std::endl;
	  return ERROR_LRC_STR;
	}
	layers.push_back(Layer(j->get_str()));
	Layer &layer = layers.back();
	layer.chunks_map = j->get_str();
      } else if(index == 1) {
	Layer &layer = layers.back();
	if (j->type() != json_spirit::str_type &&
	    j->type() != json_spirit::obj_type) {
	  stringstream element;
	  json_spirit::write(*j, element);
	  *ss << "the second element of the entry "
	      << element.str() << " (first is zero) "
	      << position << " in " << description_string
	      << " is of type " << (*j).type() << " instead of string or object"
	      << std::endl;
	  return ERROR_LRC_CONFIG_OPTIONS;
	}
	if (j->type() == json_spirit::str_type) {
	  int err = get_json_str_map(j->get_str(), *ss, &layer.profile);
	  if (err)
	    return err;
	} else if (j->type() == json_spirit::obj_type) {
	  json_spirit::mObject o = j->get_obj();

	  for (map<string, json_spirit::mValue>::iterator i = o.begin();
	       i != o.end();
	       ++i) {
	    layer.profile[i->first] = i->second.get_str();
	  }
	}
      } else {
	  // ignore trailing elements
      }
    }
  }
  return 0;
}

int ErasureCodeLrc::layers_init(ostream *ss)
{
  ErasureCodePluginRegistry &registry = ErasureCodePluginRegistry::instance();
  for (unsigned int i = 0; i < layers.size(); i++) {
    Layer &layer = layers[i];
    int position = 0;
    for(std::string::iterator it = layer.chunks_map.begin();
	it != layer.chunks_map.end();
	++it) {
      if (*it == 'D')
	layer.data.push_back(position);
      if (*it == 'c')
	layer.coding.push_back(position);
      if (*it == 'c' || *it == 'D') {
        layer.chunks_as_set.insert(position);
        layer.chunks_as_shard_set.insert(shard_id_t(position));
      }
      position++;
    }
    layer.chunks = layer.data;
    layer.chunks.insert(layer.chunks.end(),
			layer.coding.begin(), layer.coding.end());
    if (layer.profile.find("k") == layer.profile.end())
      layer.profile["k"] = stringify(layer.data.size());
    if (layer.profile.find("m") == layer.profile.end())
      layer.profile["m"] = stringify(layer.coding.size());
    if (layer.profile.find("plugin") == layer.profile.end())
      layer.profile["plugin"] = "isa";
    if (layer.profile.find("technique") == layer.profile.end())
      layer.profile["technique"] = "reed_sol_van";
    int err = registry.factory(layer.profile["plugin"],
			       directory,
			       layer.profile,
			       &layer.erasure_code,
			       ss);
    if (err)
      return err;
  }
  return 0;
}

int ErasureCodeLrc::layers_sanity_checks(const string &description_string,
					 ostream *ss) const
{
  int position = 0;

  if (layers.size() < 1) {
    *ss << "layers parameter has " << layers.size()
	<< " which is less than the minimum of one. "
	<< description_string << std::endl;
    return ERROR_LRC_LAYERS_COUNT;
  }
  for (vector<Layer>::const_iterator layer = layers.begin();
       layer != layers.end();
       ++layer) {
    if (chunk_count != layer->chunks_map.length()) {
      *ss << "the first element of the array at position "
	  << position << " (starting from zero) "
	  << " is the string '" << layer->chunks_map
	  << " found in the layers parameter "
	  << description_string << ". It is expected to be "
	  << chunk_count << " characters long but is "
	  << layer->chunks_map.length() << " characters long instead "
	  << std::endl;
      return ERROR_LRC_MAPPING_SIZE;
    }
  }
  return 0;
}

int ErasureCodeLrc::parse(ErasureCodeProfile &profile,
			  ostream *ss)
{
  int r = ErasureCode::parse(profile, ss);
  if (r)
    return r;

  return parse_rule(profile, ss);
}

const string ErasureCodeLrc::DEFAULT_KML("-1");

int ErasureCodeLrc::parse_kml(ErasureCodeProfile &profile,
			      ostream *ss)
{
  int err = ErasureCode::parse(profile, ss);
  const int DEFAULT_INT = -1;
  int k, m, l;
  err |= to_int("k", profile, &k, DEFAULT_KML, ss);
  err |= to_int("m", profile, &m, DEFAULT_KML, ss);
  err |= to_int("l", profile, &l, DEFAULT_KML, ss);

  if (k == DEFAULT_INT && m == DEFAULT_INT && l == DEFAULT_INT)
    return err;

  if ((k != DEFAULT_INT || m != DEFAULT_INT || l != DEFAULT_INT) &&
      (k == DEFAULT_INT || m == DEFAULT_INT || l == DEFAULT_INT)) {
    *ss << "All of k, m, l must be set or none of them in "
	<< profile << std::endl;
    return ERROR_LRC_ALL_OR_NOTHING;
  }

  const char *generated[] = { "mapping",
			      "layers",
			      "crush-steps" };

  for (int i = 0; i < 3; i++) {
    if (profile.count(generated[i])) {
      *ss << "The " << generated[i] << " parameter cannot be set "
	  << "when k, m, l are set in " << profile << std::endl;
      return ERROR_LRC_GENERATED;
    }
  }

  if (l == 0 || (k + m) % l) {
    *ss << "k + m must be a multiple of l in "
	<< profile << std::endl;
    return ERROR_LRC_K_M_MODULO;
  }

  int local_group_count = (k + m) / l;

  if (k % local_group_count) {
    *ss << "k must be a multiple of (k + m) / l in "
	<< profile << std::endl;
    return ERROR_LRC_K_MODULO;
  }

  if (m % local_group_count) {
    *ss << "m must be a multiple of (k + m) / l in "
	<< profile << std::endl;
    return ERROR_LRC_M_MODULO;
  }

  string mapping;
  for (int i = 0; i < local_group_count; i++) {
    mapping += string(k / local_group_count, 'D') +
      string(m / local_group_count, '_') + "_";
  }
  profile["mapping"] = mapping;

  string layers = "[ ";

  // global layer
  layers += " [ \"";
  for (int i = 0; i < local_group_count; i++) {
    layers += string(k / local_group_count, 'D') +
      string(m / local_group_count, 'c') + "_";
  }
  layers += "\", \"\" ],";

  // local layers
  for (int i = 0; i < local_group_count; i++) {
    layers += " [ \"";
    for (int j = 0; j < local_group_count; j++) {
      if (i == j)
	layers += string(l, 'D') + "c";
      else
	layers += string(l + 1, '_');
    }
    layers += "\", \"\" ],";
  }
  profile["layers"] = layers + "]";

  ErasureCodeProfile::const_iterator parameter;
  string rule_locality;
  parameter = profile.find("crush-locality");
  if (parameter != profile.end())
    rule_locality = parameter->second;
  string rule_failure_domain = "host";
  parameter = profile.find("crush-failure-domain");
  if (parameter != profile.end())
    rule_failure_domain = parameter->second;

  if (rule_locality != "") {
    rule_steps.clear();
    rule_steps.push_back(Step("choose", rule_locality,
				 local_group_count));
    rule_steps.push_back(Step("chooseleaf", rule_failure_domain,
				 l + 1));
  } else if (rule_failure_domain != "") {
    rule_steps.clear();
    rule_steps.push_back(Step("chooseleaf", rule_failure_domain, 0));
  }

  return err;
}

int ErasureCodeLrc::parse_rule(ErasureCodeProfile &profile,
				  ostream *ss)
{
  int err = 0;
  err |= to_string("crush-root", profile,
		   &rule_root,
		   "default", ss);
  err |= to_string("crush-device-class", profile,
		   &rule_device_class,
		   "", ss);
  if (err) {
    return err;
  }
  if (profile.count("crush-steps") != 0) {
    rule_steps.clear();
    string str = profile.find("crush-steps")->second;
    json_spirit::mArray description;
    try {
      json_spirit::mValue json;
      json_spirit::read_or_throw(str, json);

      if (json.type() != json_spirit::array_type) {
	*ss << "crush-steps='" << str
	    << "' must be a JSON array but is of type "
	    << json.type() << " instead" << std::endl;
	return ERROR_LRC_ARRAY;
      }
      description = json.get_array();
    } catch (json_spirit::Error_position &e) {
      *ss << "failed to parse crush-steps='" << str << "'"
	  << " at line " << e.line_ << ", column " << e.column_
	  << " : " << e.reason_ << std::endl;
      return ERROR_LRC_PARSE_JSON;
    }

    int position = 0;
    for (vector<json_spirit::mValue>::iterator i = description.begin();
	 i != description.end();
	 ++i, position++) {
      if (i->type() != json_spirit::array_type) {
	stringstream json_string;
	json_spirit::write(*i, json_string);
	*ss << "element of the array "
	    << str << " must be a JSON array but "
	    << json_string.str() << " at position " << position
	    << " is of type " << i->type() << " instead" << std::endl;
	return ERROR_LRC_ARRAY;
      }
      int r = parse_rule_step(str, i->get_array(), ss);
      if (r)
	return r;
    }
  }
  return 0;
}

int ErasureCodeLrc::parse_rule_step(const string &description_string,
				       json_spirit::mArray description,
				       ostream *ss)
{
  stringstream json_string;
  json_spirit::write(description, json_string);
  string op;
  string type;
  int n = 0;
  int position = 0;
  for (vector<json_spirit::mValue>::iterator i = description.begin();
       i != description.end();
       ++i, position++) {
    if ((position == 0 || position == 1) &&
	i->type() != json_spirit::str_type) {
      *ss << "element " << position << " of the array "
	  << json_string.str() << " found in " << description_string
	  << " must be a JSON string but is of type "
	  << i->type() << " instead" << std::endl;
      return position == 0 ? ERROR_LRC_RULE_OP : ERROR_LRC_RULE_TYPE;
    }
    if (position == 2 && i->type() != json_spirit::int_type) {
      *ss << "element " << position << " of the array "
	  << json_string.str() << " found in " << description_string
	  << " must be a JSON int but is of type "
	  << i->type() << " instead" << std::endl;
      return ERROR_LRC_RULE_N;
    }

    if (position == 0)
      op = i->get_str();
    if (position == 1)
      type = i->get_str();
    if (position == 2)
      n = i->get_int();
  }
  rule_steps.push_back(Step(op, type, n));
  return 0;
}

int ErasureCodeLrc::init(ErasureCodeProfile &profile,
			 ostream *ss)
{
  int r;

  r = parse_kml(profile, ss);
  if (r)
    return r;

  r = parse(profile, ss);
  if (r)
    return r;

  json_spirit::mArray description;
  r = layers_description(profile, &description, ss);
  if (r)
    return r;

  string description_string = profile.find("layers")->second;

  dout(10) << "init(" << description_string << ")" << dendl;

  r = layers_parse(description_string, description, ss);
  if (r)
    return r;

  r = layers_init(ss);
  if (r)
    return r;

  if (profile.count("mapping") == 0) {
    *ss << "the 'mapping' profile is missing from " << profile;
    return ERROR_LRC_MAPPING;
  }
  string mapping = profile.find("mapping")->second;
  data_chunk_count = count(begin(mapping), end(mapping), 'D');
  chunk_count = mapping.length();

  r = layers_sanity_checks(description_string, ss);
  if (r)
    return r;

  //
  // When initialized with kml, the profile parameters
  // that were generated should not be stored because
  // they would otherwise be exposed to the caller.
  //
  if (profile.find("l") != profile.end() &&
      profile.find("l")->second != DEFAULT_KML) {
    profile.erase("mapping");
    profile.erase("layers");
  }
  ErasureCode::init(profile, ss);
  return 0;
}

set<int> ErasureCodeLrc::get_erasures(const set<int> &want,
				      const set<int> &available) const
{
  set<int> result;
  set_difference(want.begin(), want.end(),
		 available.begin(), available.end(),
		 inserter(result, result.end()));
  return result;
}

shard_id_set ErasureCodeLrc::get_erasures(const shard_id_set &want,
				      const shard_id_set &available) const
{
  return shard_id_set::difference(want, available);
}

unsigned int ErasureCodeLrc::get_chunk_size(unsigned int stripe_width) const
{
  return layers.front().erasure_code->get_chunk_size(stripe_width);
}

size_t ErasureCodeLrc::get_minimum_granularity()
{
  return layers.front().erasure_code->get_minimum_granularity();
}

void p(const shard_id_set &s) { cerr << s; } // for gdb

template <typename OnStep>
bool ErasureCodeLrc::walk_layers(
    const shard_id_set& want, const shard_id_set& available,
    DecodeMode mode, OnStep on_step) const
{
  shard_id_set known = available;
  shard_id_set blocked; // Missing shards of layers skipped during this pass.
  auto next = layers.rbegin();
  while (!known.includes(want)) {
    if (next == layers.rend()) {
      return false;
    }
    const auto& layer = *next++;
    auto missing = shard_id_set::difference(layer.chunks_as_shard_set, known);
    if (missing.empty() ||
        (mode == DecodeMode::direct && (missing & want).empty())) {
      continue;
    }
    if (missing.size() > layer.erasure_code->get_coding_chunk_count()) {
      if (mode == DecodeMode::iterative) {
        blocked.insert(missing);
      }
      continue;
    }

    on_step(layer, missing);
    known.insert(missing);
    // Restore local priority only if a skipped layer gained an input.
    if (!(missing & blocked).empty()) {
      next = layers.rbegin();
      blocked.clear();
    }
  }
  return true;
}

std::optional<ErasureCodeLrc::DecodePlan> ErasureCodeLrc::build_decode_plan(
    const shard_id_set& want, const shard_id_set& available) const
{
  DecodePlan plan;
  auto record_step = [&](const Layer& layer, const shard_id_set& missing) {
    plan.push_back({layer, missing});
  };
  if (!walk_layers(want, available, DecodeMode::iterative, record_step)) {
    return std::nullopt;
  }
  return plan;
}

[[deprecated]]
int ErasureCodeLrc::_minimum_to_decode(const set<int> &want_to_read,
                                       const set<int> &available_chunks,
                                       set<int> *minimum)
{
  shard_id_set shards;
  int r = _minimum_to_decode(want_to_read, available_chunks, &shards);
  if (r == 0) {
    minimum->clear();
    for (auto shard : shards) {
      minimum->insert(int(shard));
    }
  }
  return r;
}

int ErasureCodeLrc::_minimum_to_decode(const shard_id_set &want_to_read,
                                       const shard_id_set &available_chunks,
                                       shard_id_set *minimum)
{
  dout(20) << __func__ << " want_to_read " << want_to_read
           << " available_chunks " << available_chunks << dendl;

  shard_id_set inputs = want_to_read;
  auto collect_inputs = [&](const Layer& layer, const shard_id_set&) {
    inputs.insert(layer.chunks_as_shard_set);
  };
  if (walk_layers(want_to_read, available_chunks, DecodeMode::direct,
                  collect_inputs)) {
    // Exclude shards supplied by the repairs themselves.
    *minimum = inputs & available_chunks;
  } else {
    // Preserve the fallback policy: require all erasures to be recoverable
    // and read all available shards.
    shard_id_set all;
    all.insert_range(shard_id_t(0), get_chunk_count());
    if (!walk_layers(all, available_chunks, DecodeMode::iterative,
                     [](const Layer&, const shard_id_set&) {})) {
      derr << __func__ << " not enough chunks in " << available_chunks
           << " to read " << want_to_read << dendl;
      return -EIO;
    }
    *minimum = available_chunks;
  }
  dout(20) << __func__ << " minimum = " << *minimum << dendl;
  return 0;
}

IGNORE_DEPRECATED
[[deprecated]]
int ErasureCodeLrc::encode_chunks(const set<int> &want_to_encode,
				  map<int, bufferlist> *encoded)
{
  unsigned int top = layers.size();
  for (vector<Layer>::reverse_iterator i = layers.rbegin();
       i != layers.rend();
       ++i) {
    --top;
    if (includes(i->chunks_as_set.begin(), i->chunks_as_set.end(),
		 want_to_encode.begin(), want_to_encode.end()))
      break;
  }

  for (unsigned int i = top; i < layers.size(); ++i) {
    const Layer &layer = layers[i];
    set<int> layer_want_to_encode;
    map<int, bufferlist> layer_encoded;
    int j = 0;
    for (const auto& c : layer.chunks) {
      std::swap(layer_encoded[j], (*encoded)[c]);
      if (want_to_encode.find(c) != want_to_encode.end())
	layer_want_to_encode.insert(j);
      j++;
    }
    int err = layer.erasure_code->encode_chunks(layer_want_to_encode,
						&layer_encoded);
    j = 0;
    for (const auto& c : layer.chunks) {
      std::swap(layer_encoded[j++], (*encoded)[c]);
    }
    if (err) {
      derr << __func__ << " layer " << layer.chunks_map
	   << " failed with " << err << " trying to encode "
	   << layer_want_to_encode << dendl;
      return err;
    }
  }
  return 0;
}
END_IGNORE_DEPRECATED

int ErasureCodeLrc::encode_chunks(const shard_id_map<bufferptr> &in,
                                  shard_id_map<bufferptr> &out)
{
  unsigned int chunk_size = 0;
  shard_id_set all_shards;
  auto& nonconst_in = const_cast<shard_id_map<bufferptr>&>(in);

  for (const auto& [shard, ptr] : in) {
    all_shards.insert(shard);
    if (chunk_size == 0) chunk_size = ptr.length();
    else ceph_assert(chunk_size == ptr.length());
  }

  unsigned int top = layers.size();
  shard_id_set out_shards;
  for (const auto& [shard, ptr] : out) {
    out_shards.insert(shard);
    all_shards.insert(shard);
    if (chunk_size == 0) chunk_size = ptr.length();
    else ceph_assert(chunk_size == ptr.length());
  }

  for (vector<Layer>::reverse_iterator i = layers.rbegin(); i != layers.rend(); ++i) {
    --top;
    if (i->chunks_as_shard_set.includes(all_shards)) {
      break;
    }
  }

  for (unsigned int i = top; i < layers.size(); ++i) {
    const Layer &layer = layers[i];
    shard_id_map<bufferptr> layer_in(get_chunk_count());
    shard_id_map<bufferptr> layer_out(get_chunk_count());
    shard_id_t j;
    for (const auto& c : layer.chunks) {
      if (nonconst_in.contains(shard_id_t(c)))
        layer_in[j] = nonconst_in[shard_id_t(c)];
      if (out.contains(shard_id_t(c)))
        layer_out[j] = out[shard_id_t(c)];
      ++j;
    }
    int err = layer.erasure_code->encode_chunks(layer_in, layer_out);
    
    if (err) {
      derr << __func__ << " layer " << layer.chunks_map
 	    << " failed with " << err << " trying to encode "
 	    << dendl;
      return err;
    }
  }
  return 0;
}

IGNORE_DEPRECATED
[[deprecated]]
int ErasureCodeLrc::decode_chunks(const set<int> &want_to_read,
				  const map<int, bufferlist> &chunks,
				  map<int, bufferlist> *decoded)
{
  shard_id_set available;
  for (int shard : chunks | std::views::keys) {
    available.insert(shard_id_t(shard));
  }
  auto plan = build_decode_plan(want_to_read, available);
  if (!plan) {
    derr << __func__ << " not enough chunks in " << available
         << " to read " << want_to_read << dendl;
    return -EIO;
  }

  for (const auto& [layer, erasures] : *plan) {
    set<int> layer_want;
    map<int, bufferlist> layer_chunks;
    map<int, bufferlist> layer_decoded;
    int j = 0;
    for (int shard : layer.chunks) {
      // Use decoded for inputs recovered by earlier steps. Request every
      // output of this step, including intermediate shards.
      if (erasures.contains(shard_id_t(shard))) {
        layer_want.insert(j);
      } else {
        layer_chunks[j] = (*decoded)[shard];
      }
      layer_decoded[j] = (*decoded)[shard];
      ++j;
    }
    int err = layer.erasure_code->decode_chunks(layer_want, layer_chunks,
                                                 &layer_decoded);
    if (err) {
      derr << __func__ << " layer " << layer.chunks_map
           << " failed with " << err << " trying to decode "
           << layer_want << " with " << available << dendl;
      return err;
    }
    j = 0;
    for (int shard : layer.chunks) {
      (*decoded)[shard] = layer_decoded[j++];
    }
  }
  return 0;
}
END_IGNORE_DEPRECATED

int ErasureCodeLrc::decode_chunks(const shard_id_set &want_to_read,
                                  shard_id_map<bufferptr> &in,
                                  shard_id_map<bufferptr> &out)
{
  shard_id_set available_chunks;
  unsigned int chunk_size = 0;

  for (const auto& [shard, ptr] : in) {
    if (chunk_size == 0) chunk_size = ptr.length();
    else ceph_assert(chunk_size == ptr.length());
    available_chunks.insert(shard);
  }

  for (const auto& [shard, ptr] : out) {
    if (chunk_size == 0) {
      chunk_size = ptr.length();
    } else {
      ceph_assert(chunk_size == ptr.length());
    }
  }

  auto plan = build_decode_plan(want_to_read, available_chunks);
  if (!plan) {
    derr << __func__ << " not enough chunks in " << available_chunks
         << " to read " << want_to_read << dendl;
    return -EIO;
  }

  // Allocate scratch space lazily for intermediate shards outside out.
  shard_id_map<bufferptr> scratch(get_chunk_count());
  auto chunk = [&](shard_id_t s) -> bufferptr& {
    if (in.contains(s)) {
      return in[s];
    }
    if (out.contains(s)) {
      return out[s];
    }
    if (!scratch.contains(s)) {
      scratch[s] = buffer::create_page_aligned(chunk_size);
    }
    return scratch[s];
  };

  for (const auto& [layer, erasures] : *plan) {
    shard_id_set layer_want;
    shard_id_map<bufferptr> layer_in(layer.chunks.size());
    shard_id_map<bufferptr> layer_out(layer.chunks.size());
    shard_id_t j;
    for (int shard : layer.chunks) {
      shard_id_t s(shard);
      if (erasures.contains(s)) {
        layer_want.insert(j);
        layer_out[j] = chunk(s);
      } else {
        layer_in[j] = chunk(s);
      }
      ++j;
    }
    int err = layer.erasure_code->decode_chunks(layer_want, layer_in, layer_out);
    if (err) {
      derr << __func__ << " layer " << layer.chunks_map
           << " failed with " << err << " trying to decode "
           << layer_want << " with " << available_chunks << dendl;
      return err;
    }
  }
  return 0;
}
