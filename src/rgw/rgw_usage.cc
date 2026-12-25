// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <string>
#include <map>

#include "rgw_rados.h"
#include "rgw_usage.h"
#include "rgw_formats.h"
#include "rgw_sal.h"

using namespace std;

static void dump_usage_categories_info(
    Formatter* formatter, const map<string, rgw_usage_data>& usage_map,
    const map<string, bool>* categories)
{
  formatter->open_array_section("categories");
  for (const auto& [category, usage] : usage_map) {
    if (categories && !categories->empty() && !categories->count(category))
      continue;
    formatter->open_object_section("entry");
    formatter->dump_string("category", category);
    formatter->dump_unsigned("bytes_sent", usage.bytes_sent);
    formatter->dump_unsigned("bytes_received", usage.bytes_received);
    formatter->dump_unsigned("ops", usage.ops);
    formatter->dump_unsigned("successful_ops", usage.successful_ops);
    formatter->close_section(); // entry
  }
  formatter->close_section(); // categories
}

static void dump_usage_total(Formatter* formatter, const rgw_usage_data& total,
                             const rgw_s3select_usage_data& s3select)
{
  formatter->open_object_section("total");
  formatter->dump_unsigned("bytes_sent", total.bytes_sent);
  formatter->dump_unsigned("bytes_received", total.bytes_received);
  formatter->dump_unsigned("ops", total.ops);
  formatter->dump_unsigned("successful_ops", total.successful_ops);
  formatter->dump_unsigned("bytes_processed", s3select.bytes_processed);
  formatter->dump_unsigned("bytes_returned", s3select.bytes_returned);
  formatter->close_section();
}

static void dump_account_summary(
    Formatter* formatter, const map<string, rgw_usage_account_data>& accounts,
    const map<string, bool>& categories)
{
  bool opened = false;
  for (const auto& [id, usage] : accounts) {
    rgw_usage_data total;
    for (const auto& [category, data] : usage.categories) {
      if (categories.empty() || categories.count(category)) {
        total.aggregate(data);
      }
    }
    const auto s3select = categories.empty() || categories.count("s3select")
        ? usage.s3select : rgw_s3select_usage_data{};
    if (!total.ops && !s3select.bytes_processed && !s3select.bytes_returned) {
      continue;
    }
    if (!opened) {
      formatter->open_array_section("account_summary");
      opened = true;
    }
    formatter->open_object_section("account");
    formatter->dump_string("account_id", id);
    dump_usage_categories_info(formatter, usage.categories, &categories);
    dump_usage_total(formatter, total, s3select);
    formatter->close_section();
  }
  if (opened) {
    formatter->close_section();
  }
}

int RGWUsage::show(const DoutPrefixProvider *dpp, rgw::sal::Driver* driver,
		  rgw::sal::User* user , rgw::sal::Bucket* bucket,
		   uint64_t start_epoch, uint64_t end_epoch, bool show_log_entries,
		   bool show_log_sum,
		   map<string, bool> *categories, RGWFormatterFlusher& flusher)
{
  uint32_t max_entries = 1000;

  bool is_truncated = true;

  RGWUsageIter usage_iter;
  Formatter *formatter = flusher.get_formatter();

  map<rgw_user_bucket, rgw_usage_log_entry> usage;

  flusher.start(0);

  formatter->open_object_section("usage");
  if (show_log_entries) {
    formatter->open_array_section("entries");
  }
  string last_owner;
  bool user_section_open = false;
  map<string, rgw_usage_log_entry> summary_map;
  int ret;

  while (is_truncated) {
    if (bucket) {
      ret = bucket->read_usage(dpp, start_epoch, end_epoch, max_entries, &is_truncated,
			       usage_iter, usage);
    } else if (user) {
      ret = user->read_usage(dpp, start_epoch, end_epoch, max_entries, &is_truncated,
			     usage_iter, usage);
    } else {
      ret = driver->read_all_usage(dpp, start_epoch, end_epoch, max_entries, &is_truncated,
				  usage_iter, usage);
    }

    if (ret == -ENOENT) {
      ret = 0;
      is_truncated = false;
    }

    if (ret < 0) {
      return ret;
    }

    map<rgw_user_bucket, rgw_usage_log_entry>::iterator iter;
    for (iter = usage.begin(); iter != usage.end(); ++iter) {
      const rgw_user_bucket& ub = iter->first;
      const rgw_usage_log_entry& entry = iter->second;

      if (show_log_entries) {
        if (ub.user.compare(last_owner) != 0) {
          if (user_section_open) {
            formatter->close_section();
            formatter->close_section();
          }
          formatter->open_object_section("user");
          formatter->dump_string("user", ub.user);
          formatter->open_array_section("buckets");
          user_section_open = true;
          last_owner = ub.user;
        }
        formatter->open_object_section("bucket");
        formatter->dump_string("bucket", ub.bucket);
        utime_t ut(entry.epoch, 0);
        ut.gmtime(formatter->dump_stream("time"));
        formatter->dump_int("epoch", entry.epoch);
        string owner = entry.owner.to_str();
        string payer = entry.payer.to_str();
        formatter->dump_string("owner", owner);
        if (!payer.empty() && payer != owner) {
          formatter->dump_string("payer", payer);
        }

        dump_usage_categories_info(formatter, entry.usage_map, categories);

        formatter->open_object_section("s3select");
        if (!categories || categories->empty() || categories->count("s3select")) {
          formatter->dump_unsigned("bytes_processed", entry.s3select_usage.bytes_processed);
          formatter->dump_unsigned("bytes_returned", entry.s3select_usage.bytes_returned);
        }
        formatter->close_section(); // s3select

        formatter->close_section(); // bucket
        flusher.flush();
      }

      summary_map[ub.user].aggregate(entry, categories);
    }
  }
  if (show_log_entries) {
    if (user_section_open) {
      formatter->close_section(); // buckets
      formatter->close_section(); //user
    }
    formatter->close_section(); // entries
  }

  if (show_log_sum) {
    formatter->open_array_section("summary");
    map<string, rgw_usage_account_data> account_summary;
    map<string, rgw_usage_log_entry>::iterator siter;
    for (siter = summary_map.begin(); siter != summary_map.end(); ++siter) {
      const rgw_usage_log_entry& entry = siter->second;
      formatter->open_object_section("user");
      formatter->dump_string("user", siter->first);
      dump_usage_categories_info(formatter, entry.usage_map, categories);
      rgw_usage_data total_usage;
      entry.sum(total_usage, *categories);
      dump_usage_total(formatter, total_usage, entry.s3select_usage);

      formatter->close_section(); // user

      flusher.flush();
      for (const auto& [id, usage] : entry.account_usage) {
        account_summary[id].aggregate(usage);
      }
    }

    formatter->close_section(); // summary
    dump_account_summary(formatter, account_summary, *categories);
  }

  formatter->close_section(); // usage
  flusher.flush();

  return 0;
}

int RGWUsage::trim(const DoutPrefixProvider *dpp, rgw::sal::Driver* driver,
		   rgw::sal::User* user , rgw::sal::Bucket* bucket,
		   uint64_t start_epoch, uint64_t end_epoch, optional_yield y)
{
  if (bucket) {
    return bucket->trim_usage(dpp, start_epoch, end_epoch, y);
  } else if (user) {
    return user->trim_usage(dpp, start_epoch, end_epoch, y);
  } else {
    return driver->trim_all_usage(dpp, start_epoch, end_epoch, y);
  }
}

int RGWUsage::clear(const DoutPrefixProvider *dpp, rgw::sal::Driver* driver, optional_yield y)
{
  return driver->clear_usage(dpp, y);
}
