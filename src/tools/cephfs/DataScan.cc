// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2015 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "DataScan.h"

#include <fmt/format.h>

#include <algorithm>
#include <fstream>
#include <sstream>
#include <utility>

#include "common/debug.h"

#include "cls/cephfs/cls_cephfs_client.h"
#include "common/ceph_argparse.h"
#include "common/errno.h"
#include "include/ceph_fs.h"
#include "include/compat.h"
#include "include/util.h"
#include "mds/CDentry.h"
#include "mds/CInode.h"
#include "mds/InoTable.h"
#include "mds/SnapServer.h"
#include "mds/snap.h" // for struct sr_t

#include "PgFiles.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_prefix *_dout << "datascan." << __func__ << ": "

using namespace std;

void DataScan::usage()
{
  std::cout << "Usage: \n"
    << "  cephfs-data-scan init [--force-init] [--force-corrupt]\n"
    << "  cephfs-data-scan scan_extents [--force-pool] [--worker_n N --worker_m M] [<data pool name> [<extra data pool name> ...]]\n"
    << "  cephfs-data-scan scan_inodes [--force-pool] [--force-corrupt] [--worker_n N --worker_m M] [<data pool name>]\n"
    << "  cephfs-data-scan pg_files <path> <pg id> [<pg id>...]\n"
    << "  cephfs-data-scan scan_links\n"
    << "\n"
    << "    --force-corrupt: overrite apparently corrupt structures\n"
    << "    --force-init: write root inodes even if they exist\n"
    << "    --force-pool: use data pool even if it is not in FSMap\n"
    << "    --worker_m: Maximum number of workers\n"
    << "    --worker_n: Worker number, range 0-(worker_m-1)\n"
    << "\n"
    << "  cephfs-data-scan scan_frags [--force-corrupt]\n"
    << "  cephfs-data-scan cleanup [<data pool name>]\n"
    << std::endl;

  generic_client_usage();
}

bool DataScan::parse_kwarg(
    const std::vector<const char*> &args,
    std::vector<const char *>::const_iterator &i,
    int *r)
{
  if (i + 1 == args.end()) {
    return false;
  }

  const std::string arg(*i);
  const std::string val(*(i + 1));

  if (arg == std::string("--output-dir")) {
    if (driver != NULL) {
      derr << "Unexpected --output-dir: output already selected!" << dendl;
      *r = -EINVAL;
      return false;
    }
    dout(4) << "Using local file output to '" << val << "'" << dendl;
    driver = new LocalFileDriver(val, data_io);
    return true;
  } else if (arg == std::string("--worker_n")) {
    std::string err;
    worker_n = strict_strtoll(val.c_str(), 10, &err);
    if (!err.empty()) {
      std::cerr << "Invalid worker number '" << val << "'" << std::endl;
      *r = -EINVAL;
      return false;
    }
    return true;
  } else if (arg == std::string("--worker_m")) {
    std::string err;
    worker_m = strict_strtoll(val.c_str(), 10, &err);
    if (!err.empty()) {
      std::cerr << "Invalid worker count '" << val << "'" << std::endl;
      *r = -EINVAL;
      return false;
    }
    return true;
  } else if (arg == std::string("--filter-tag")) {
    filter_tag = val;
    dout(10) << "Applying tag filter: '" << filter_tag << "'" << dendl;
    return true;
  } else if (arg == std::string("--filesystem")) {
    Filesystem const* fs;
    *r = fsmap->parse_filesystem(val, &fs);
    if (*r != 0) {
      std::cerr << "Invalid filesystem '" << val << "'" << std::endl;
      return false;
    }
    fscid = fs->get_fscid();
    return true;
  } else if (arg == std::string("--alternate-pool")) {
    metadata_pool_name = val;
    return true;
  } else if (arg == std::string("--progress_update_interval")) {
    std::string err;
    progress_update_interval = std::chrono::seconds(strict_strtoll(val.c_str(), 10, &err));
    if (!err.empty()) {
      std::cerr << "Invalid progress update interval '" << val << "'" << std::endl;
      *r = -EINVAL;
      return false;
    }
    return true;
  } else {
    return false;
  }
}

bool DataScan::parse_arg(
    const std::vector<const char*> &args,
    std::vector<const char *>::const_iterator &i)
{
  const std::string arg(*i);
  if (arg == "--force-pool") {
    force_pool = true;
    return true;
  } else if (arg == "--force-corrupt") {
    force_corrupt = true;
    return true;
  } else if (arg == "--force-init") {
    force_init = true;
    return true;
  } else {
    return false;
  }
}

int DataScan::main(const std::vector<const char*> &args)
{
  // Parse args
  // ==========
  if (args.size() < 1) {
    cerr << "missing position argument" << std::endl;
    return -EINVAL;
  }

  // Common RADOS init: open metadata pool
  // =====================================
  int r = rados.init_with_context(g_ceph_context);
  if (r < 0) {
    derr << "RADOS unavailable" << dendl;
    return r;
  }


  std::string const &command = args[0];
  std::string data_pool_name;
  std::set<std::string> extra_data_pool_names;

  std::string pg_files_path;
  std::set<pg_t> pg_files_pgs;

  // Consume any known --key val or --flag arguments
  for (std::vector<const char *>::const_iterator i = args.begin() + 1;
       i != args.end(); ++i) {
    if (parse_kwarg(args, i, &r)) {
      // Skip the kwarg value field
      ++i;
      continue;
    } else if (r) {
      return r;
    }

    if (parse_arg(args, i)) {
      continue;
    }

    // Trailing positional arguments
    if (command == "scan_extents") {
      if (data_pool_name.empty()) {
	data_pool_name = *i;
      } else if (*i != data_pool_name) {
	extra_data_pool_names.insert(*i);
      }
      continue;
    }

    // Trailing positional argument
    if (i + 1 == args.end() &&
        (command == "scan_inodes"
         || command == "cleanup")) {
      data_pool_name = *i;
      continue;
    }

    if (command == "pg_files") {
      if (i == args.begin() + 1) {
        pg_files_path = *i;
        continue;
      } else {
        pg_t pg;
        bool parsed = pg.parse(*i);
        if (!parsed) {
          std::cerr << "Invalid PG '" << *i << "'" << std::endl;
          return -EINVAL;
        } else {
          pg_files_pgs.insert(pg);
          continue;
        }
      }

    }

    // Fall through: unhandled
    std::cerr << "Unknown argument '" << *i << "'" << std::endl;
    return -EINVAL;
  }

  // If caller didn't specify a namespace, try to pick
  // one if only one exists
  if (fscid == FS_CLUSTER_ID_NONE) {
    if (fsmap->filesystem_count() == 1) {
      fscid = fsmap->get_filesystem().get_fscid();
    } else {
      std::cerr << "Specify a filesystem with --filesystem" << std::endl;
      return -EINVAL;
    }
  }
  auto& fs = fsmap->get_filesystem(fscid);

  // Default to output to metadata pool
  if (driver == NULL) {
    driver = new MetadataDriver();
    driver->set_force_corrupt(force_corrupt);
    driver->set_force_init(force_init);
    dout(4) << "Using metadata pool output" << dendl;
  }

  dout(4) << "connecting to RADOS..." << dendl;
  r = rados.connect();
  if (r < 0) {
    std::cerr << "couldn't connect to cluster: " << cpp_strerror(r)
              << std::endl;
    return r;
  }

  r = driver->init(rados, metadata_pool_name, fsmap, fscid);
  if (r < 0) {
    return r;
  }

  if (command == "pg_files") {
    auto pge = PgFiles(objecter, pg_files_pgs);
    pge.init();
    return pge.scan_path(pg_files_path);
  }

  bool autodetect_data_pools = false;

  // Initialize data_io for those commands that need it
  if (command == "scan_inodes" ||
      command == "scan_extents" ||
      command == "cleanup") {
    data_pool_id = fs.get_mds_map().get_first_data_pool();

    std::string pool_name;
    r = rados.pool_reverse_lookup(data_pool_id, &pool_name);
    if (r < 0) {
      std::cerr << "Failed to resolve data pool: " << cpp_strerror(r)
		<< std::endl;
      return r;
    }

    if (data_pool_name.empty()) {
      autodetect_data_pools = true;
      data_pool_name = pool_name;
    } else if (data_pool_name != pool_name) {
      std::cerr << "Warning: pool '" << data_pool_name << "' is not the "
        "main CephFS data pool!" << std::endl;
      if (!force_pool) {
        std::cerr << "Use --force-pool to continue" << std::endl;
        return -EINVAL;
      }

      data_pool_id = rados.pool_lookup(data_pool_name.c_str());
      if (data_pool_id < 0) {
	std::cerr << "Data pool '" << data_pool_name << "' not found!"
		  << std::endl;
	return -ENOENT;
      }
    }

    dout(4) << "data pool '" << data_pool_name << "' has ID " << data_pool_id
	    << dendl;

    dout(4) << "opening data pool '" << data_pool_name << "'" << dendl;
    r = rados.ioctx_create(data_pool_name.c_str(), data_io);
    if (r != 0) {
      return r;
    }
  }

  // Initialize extra data_ios for those commands that need it
  if (command == "scan_extents") {
    if (autodetect_data_pools) {
      ceph_assert(extra_data_pool_names.empty());

      for (auto &pool_id : fs.get_mds_map().get_data_pools()) {
	if (pool_id == data_pool_id) {
	  continue;
	}

	std::string pool_name;
	r = rados.pool_reverse_lookup(pool_id, &pool_name);
	if (r < 0) {
	  std::cerr << "Failed to resolve data pool: " << cpp_strerror(r)
		    << std::endl;
	  return r;
	}
	extra_data_pool_names.insert(pool_name);
      }
    }

    for (auto &data_pool_name: extra_data_pool_names) {
      int64_t pool_id = rados.pool_lookup(data_pool_name.c_str());
      if (data_pool_id < 0) {
	std::cerr << "Data pool '" << data_pool_name << "' not found!" << std::endl;
	return -ENOENT;
      } else {
	dout(4) << "data pool '" << data_pool_name << "' has ID " << pool_id
		<< dendl;
      }

      if (!fs.get_mds_map().is_data_pool(pool_id)) {
	std::cerr << "Warning: pool '" << data_pool_name << "' is not a "
	  "CephFS data pool!" << std::endl;
	if (!force_pool) {
	  std::cerr << "Use --force-pool to continue" << std::endl;
	  return -EINVAL;
	}
      }

      dout(4) << "opening data pool '" << data_pool_name << "'" << dendl;
      extra_data_ios.push_back({});
      r = rados.ioctx_create(data_pool_name.c_str(), extra_data_ios.back());
      if (r != 0) {
	return r;
      }
    }
  }

  // Initialize metadata_io from MDSMap for scan_frags
  if (command == "scan_frags" || command == "scan_links") {
    auto& fs = fsmap->get_filesystem(fscid);
    int64_t const metadata_pool_id = fs.get_mds_map().get_metadata_pool();

    dout(4) << "resolving metadata pool " << metadata_pool_id << dendl;
    int r = rados.pool_reverse_lookup(metadata_pool_id, &metadata_pool_name);
    if (r < 0) {
      std::cerr << "Pool " << metadata_pool_id
        << " identified in MDS map not found in RADOS!" << std::endl;
      return r;
    }

    r = rados.ioctx_create(metadata_pool_name.c_str(), metadata_io);
    if (r != 0) {
      return r;
    }

    data_pools = fs.get_mds_map().get_data_pools();
  }

  // Finally, dispatch command
  if (command == "scan_inodes") {
    return scan_inodes();
  } else if (command == "scan_extents") {
    return scan_extents();
  } else if (command == "scan_frags") {
    return scan_frags();
  } else if (command == "scan_links") {
    return scan_links();
  } else if (command == "cleanup") {
    return cleanup();
  } else if (command == "init") {
    return driver->init_roots(fs.get_mds_map().get_first_data_pool());
  } else {
    std::cerr << "Unknown command '" << command << "'" << std::endl;
    return -EINVAL;
  }
}

MetadataDriver::~MetadataDriver() = default;

int MetadataDriver::inject_unlinked_inode(
    inodeno_t inono, int mode, int64_t data_pool_id)
{
  const object_t oid = InodeStore::get_object_name(inono, frag_t(), ".inode");

  // Skip if exists
  bool already_exists = false;
  int r = root_exists(inono, &already_exists);
  if (r) {
    return r;
  }
  if (already_exists && !force_init) {
    std::cerr << "Inode 0x" << std::hex << inono << std::dec << " already"
               " exists, skipping create.  Use --force-init to overwrite"
               " the existing object." << std::endl;
    return 0;
  }

  // Compose
  InodeStore inode_data;
  auto inode = inode_data.get_inode();
  inode->ino = inono;
  inode->version = 1;
  inode->xattr_version = 1;
  inode->mode = 0500 | mode;
  // Fake dirstat.nfiles to 1, so that the directory doesn't appear to be empty
  // (we won't actually give the *correct* dirstat here though)
  inode->dirstat.nfiles = 1;

  inode->ctime = inode->mtime = ceph_clock_now();
  inode->nlink = 1;
  inode->truncate_size = -1ull;
  inode->truncate_seq = 1;
  inode->uid = g_conf()->mds_root_ino_uid;
  inode->gid = g_conf()->mds_root_ino_gid;

  // Force layout to default: should we let users override this so that
  // they don't have to mount the filesystem to correct it?
  inode->layout = file_layout_t::get_default();
  inode->layout.pool_id = data_pool_id;
  inode->dir_layout.dl_dir_hash = g_conf()->mds_default_dir_hash;

  // Assume that we will get our stats wrong, and that we may
  // be ignoring dirfrags that exist
  inode_data.damage_flags |= (DAMAGE_STATS | DAMAGE_RSTATS | DAMAGE_FRAGTREE);

  if (inono == CEPH_INO_ROOT || MDS_INO_IS_MDSDIR(inono)) {
    sr_t srnode;
    srnode.seq = 1;
    encode(srnode, inode_data.snap_blob);
  }

  // The root directory can be fragmented. Its fragtree is only in the
  // inode object. Build the fragtree from the dirfrag objects of the
  // root, so that the entries in these dirfrags stay reachable.
  if (inono == CEPH_INO_ROOT) {
    std::set<frag_t> readable;
    std::set<frag_t> corrupt;
    r = build_fragtree_from_dirfrags(inono, &inode_data.dirfragtree,
                                     &readable, &corrupt);
    if (r < 0) {
      std::cerr << "Error reading the dirfrags of the root directory: "
                << cpp_strerror(r) << std::endl;
      return r;
    }
    if (!inode_data.dirfragtree.empty()) {
      std::cout << "Root directory: found "
                << readable.size() + corrupt.size() << " dirfrag objects";
      if (!corrupt.empty()) {
        std::cout << " (" << corrupt.size() << " with a corrupt fnode)";
      }
      std::cout << ", using fragment tree "
                << std::as_const(inode_data.dirfragtree) << std::endl;
    }
  }

  // Serialize
  bufferlist inode_bl;
  encode(std::string(CEPH_FS_ONDISK_MAGIC), inode_bl);
  inode_data.encode(inode_bl, CEPH_FEATURES_SUPPORTED_DEFAULT);

  // Write
  r = metadata_io.write_full(oid.name, inode_bl);
  if (r != 0) {
    derr << "Error writing '" << oid.name << "': " << cpp_strerror(r) << dendl;
    return r;
  }

  // The MDS reads each leaf of the root when it starts. A second "init"
  // without --force-init skips the root inode that this call wrote, so
  // name both options for a corrupt leaf.
  if (inono == CEPH_INO_ROOT) {
    r = create_missing_leaves(
      inono, inode_data.dirfragtree,
      "cephfs-data-scan init --force-init --force-corrupt");
  }

  return r;
}

int MetadataDriver::root_exists(inodeno_t ino, bool *result)
{
  object_t oid = InodeStore::get_object_name(ino, frag_t(), ".inode");
  uint64_t size;
  time_t mtime;
  int r = metadata_io.stat(oid.name, &size, &mtime);
  if (r == -ENOENT) {
    *result = false;
    return 0;
  } else if (r < 0) {
    return r;
  }

  *result = true;
  return 0;
}

int MetadataDriver::init_roots(int64_t data_pool_id)
{
  int r = 0;
  r = inject_unlinked_inode(CEPH_INO_ROOT, S_IFDIR|0755, data_pool_id);
  if (r != 0) {
    return r;
  }
  r = inject_unlinked_inode(MDS_INO_MDSDIR(0), S_IFDIR, data_pool_id);
  if (r != 0) {
    return r;
  }
  bool created = false;
  r = find_or_create_dirfrag(MDS_INO_MDSDIR(0), frag_t(), &created);
  if (r != 0) {
    return r;
  }

  return 0;
}

int MetadataDriver::create_missing_leaves(inodeno_t ino,
                                          const fragtree_t &tree,
                                          std::string_view force_cmd)
{
  frag_vec_t leaves;
  tree.get_leaves(leaves);
  // Examine each leaf before the first write, so that a refused run
  // writes no dirfrag object. Some callers write the root inode object
  // before this call, so a refused run can still change that object.
  std::vector<std::pair<frag_t, uint64_t>> to_write;
  for (const auto &fg : leaves) {
    uint64_t read_version = 0;
    int r = probe_fnode(ino, fg, &read_version);
    if (r == 0) {
      continue;
    } else if (r == -EINVAL && !force_corrupt) {
      std::cerr << "Dirfrag " << fg << " of " << ino
                << " has a corrupt fnode. Run '" << force_cmd
                << "' to overwrite it." << std::endl;
      return r;
    } else if (r != -ENOENT && r != -ENODATA && r != -EINVAL) {
      std::cerr << "Error reading dirfrag " << fg << " of " << ino << ": "
                << cpp_strerror(r) << std::endl;
      return r;
    }
    to_write.emplace_back(fg, read_version);
  }

  for (const auto &[fg, read_version] : to_write) {
    bool created = false;
    int r = write_blank_fnode(ino, fg, read_version, &created);
    if (r < 0) {
      return r;
    }
    if (created) {
      std::cout << "Created blank dirfrag " << fg << " of " << ino
                << std::endl;
    }
  }
  return 0;
}

int MetadataDriver::repair_root_fragtree()
{
  const inodeno_t ino = CEPH_INO_ROOT;
  InodeStore root;
  int r = read_base_inode(ino, &root);
  if (r == -ENOENT || r == -EINVAL) {
    // The repair of other dirfrags does not need the root inode: go on.
    // Write the message in one piece, so that log lines do not split it.
    const object_t oid = InodeStore::get_object_name(ino, frag_t(), ".inode");
    std::ostringstream msg;
    msg << "Root directory: the inode object " << oid.name
        << " is missing or corrupt (" << cpp_strerror(r) << ")."
        << " The fragment tree of the root directory was not examined."
        << " 'cephfs-data-scan init' writes a new root inode"
        << " (use 'init --force-init' if the object is corrupt)."
        << std::endl;
    std::cerr << msg.str();
    return 0;
  } else if (r < 0) {
    std::cerr << "Cannot read the inode object of the root directory: "
              << cpp_strerror(r) << std::endl;
    return r;
  }

  // The fragtree agrees with the dirfrag objects if each leaf has a
  // readable fnode
  frag_vec_t leaves;
  root.dirfragtree.get_leaves(leaves);
  bool agrees = true;
  frag_vec_t readable_leaves;
  frag_vec_t corrupt_leaves;
  for (const auto &fg : leaves) {
    uint64_t read_version = 0;
    r = probe_fnode(ino, fg, &read_version);
    if (r == 0) {
      readable_leaves.push_back(fg);
      continue;
    } else if (r == -ENOENT || r == -ENODATA || r == -EINVAL) {
      dout(4) << "leaf " << fg << " of the root has no readable fnode: "
              << cpp_strerror(r) << dendl;
      if (r == -EINVAL) {
        corrupt_leaves.push_back(fg);
      }
      agrees = false;
    } else {
      std::cerr << "Error reading dirfrag " << fg << " of the root: "
                << cpp_strerror(r) << std::endl;
      return r;
    }
  }
  if (agrees) {
    dout(4) << "fragtree of the root " << std::as_const(root.dirfragtree)
            << " agrees with the dirfrag objects" << dendl;
    root_inode = std::make_unique<InodeStore>(std::move(root));
    return 0;
  }

  fragtree_t found_tree;
  std::set<frag_t> readable;
  std::set<frag_t> corrupt;
  r = build_fragtree_from_dirfrags(ino, &found_tree, &readable, &corrupt);
  if (r < 0) {
    std::cerr << "Error reading the dirfrags of the root directory: "
              << cpp_strerror(r) << std::endl;
    return r;
  }

  frag_vec_t found_leaves;
  found_tree.get_leaves(found_leaves);
  std::sort(leaves.begin(), leaves.end());
  std::sort(found_leaves.begin(), found_leaves.end());
  // Keep the fragtree if no dirfrag object tells a better one. Also keep
  // it if the new fragtree does not have a readable leaf of the old one:
  // the search stops at the first readable dirfrag, so a readable dirfrag
  // above that leaf hides it. Usually that dirfrag holds no current data,
  // for example the dirfrag 0/0 when the MDS stopped before it removed the
  // object after a split. After a merge whose removal of the old objects
  // did not finish, the opposite is true: the dirfrag above holds the
  // current data. The tool cannot tell these cases apart, so it keeps the
  // fragtree and prints each such leaf. A leaf with a corrupt fnode can
  // hold current dentries too: then stop without --force-corrupt, and
  // name the two repairs.
  bool keep = (readable.empty() && corrupt.empty()) ||
              found_leaves == leaves;
  for (const auto &fg : readable_leaves) {
    if (!std::binary_search(found_leaves.begin(), found_leaves.end(), fg)) {
      std::cout << "Root directory: dirfrag " << fg << " has a readable fnode,"
                << " but it is not a leaf of fragment tree "
                << std::as_const(found_tree) << " of the dirfrag objects"
                << std::endl;
      keep = true;
    }
  }
  bool corrupt_not_found = false;
  for (const auto &fg : corrupt_leaves) {
    if (!std::binary_search(found_leaves.begin(), found_leaves.end(), fg)) {
      std::cout << "Root directory: dirfrag " << fg << " has a corrupt fnode,"
                << " but it is not a leaf of fragment tree "
                << std::as_const(found_tree) << " of the dirfrag objects"
                << std::endl;
      keep = true;
      corrupt_not_found = true;
    }
  }
  if (keep) {
    std::cout << "Root directory: keeping fragment tree "
              << std::as_const(root.dirfragtree) << std::endl;
    if (corrupt_not_found && !force_corrupt) {
      // Each repair hides dentries: the operator selects one. Write the
      // message in one piece, so that log lines do not split it.
      std::ostringstream msg;
      msg << "Root directory: a leaf of fragment tree "
          << std::as_const(root.dirfragtree) << " has a corrupt fnode, and"
          << " fragment tree " << std::as_const(found_tree) << " of the"
          << " dirfrag objects does not have that leaf. Select one of two"
          << " repairs. 'cephfs-data-scan scan_frags --force-corrupt' keeps"
          << " fragment tree " << std::as_const(root.dirfragtree) << " and"
          << " writes a new fnode for each leaf with a corrupt fnode: the MDS"
          << " reads the dentries of the leaves of this tree, but not the"
          << " dirfrag objects that are not leaves of this tree."
          << " 'cephfs-data-scan init --force-init' writes a new root inode"
          << " with fragment tree " << std::as_const(found_tree) << " (add"
          << " --force-corrupt if a leaf of this tree has a corrupt fnode):"
          << " the MDS then reads only the dentries of the leaves of this"
          << " tree, not the other dirfrag objects, and the new root inode"
          << " does not keep the attributes and the snapshots of the old root"
          << " inode. Nothing was changed." << std::endl;
      std::cerr << msg.str();
      return -EINVAL;
    }
    r = create_missing_leaves(ino, root.dirfragtree,
                              "cephfs-data-scan scan_frags --force-corrupt");
    if (r == 0) {
      root_inode = std::make_unique<InodeStore>(std::move(root));
    }
    return r;
  }

  std::cout << "Root directory: fragment tree "
            << std::as_const(root.dirfragtree) << " does not agree with the "
            << readable.size() + corrupt.size()
            << " dirfrag objects, writing fragment tree "
            << std::as_const(found_tree) << std::endl;
  root.dirfragtree = found_tree;

  bufferlist inode_bl;
  encode(std::string(CEPH_FS_ONDISK_MAGIC), inode_bl);
  root.encode(inode_bl, CEPH_FEATURES_SUPPORTED_DEFAULT);
  const object_t oid = InodeStore::get_object_name(ino, frag_t(), ".inode");
  r = metadata_io.write_full(oid.name, inode_bl);
  if (r < 0) {
    std::cerr << "Error writing '" << oid.name << "': " << cpp_strerror(r)
              << std::endl;
    return r;
  }

  r = create_missing_leaves(ino, found_tree,
                            "cephfs-data-scan scan_frags --force-corrupt");
  if (r == 0) {
    root_inode = std::make_unique<InodeStore>(std::move(root));
  }
  return r;
}

// The maximum number of leaves that check_root_fragtree() names in its
// messages
static constexpr unsigned ROOT_CHECK_MAX_MESSAGES = 10;

int MetadataDriver::check_root_fragtree()
{
  const inodeno_t ino = CEPH_INO_ROOT;
  const object_t inode_oid =
    InodeStore::get_object_name(ino, frag_t(), ".inode");
  InodeStore root;
  int r = read_base_inode(ino, &root);
  if (r == -ENOENT || r == -EINVAL) {
    std::cerr << "Root directory: the inode object " << inode_oid.name
              << " is missing or corrupt (" << cpp_strerror(r) << ")."
              << " Run 'cephfs-data-scan init' to write a new root inode"
              << " (use 'init --force-init' if the object is corrupt)."
              << std::endl;
    return -EINVAL;
  } else if (r < 0) {
    std::cerr << "Cannot read the inode object of the root directory: "
              << cpp_strerror(r) << std::endl;
    return r == -EUCLEAN ? -EIO : r;
  }

  r = check_root_leaves(root.dirfragtree);
  if (r == 0) {
    root_inode = std::make_unique<InodeStore>(std::move(root));
  }
  return r;
}

int MetadataTool::check_root_leaves(const fragtree_t &tree, bool *leaf_missing)
{
  const inodeno_t ino = CEPH_INO_ROOT;
  const object_t inode_oid =
    InodeStore::get_object_name(ino, frag_t(), ".inode");
  if (leaf_missing) {
    *leaf_missing = false;
  }
  frag_vec_t leaves;
  tree.get_leaves(leaves);
  std::sort(leaves.begin(), leaves.end());
  unsigned bad = 0;
  bool corrupt = false;
  for (const auto &fg : leaves) {
    uint64_t read_version = 0;
    const int r = probe_fnode(ino, fg, &read_version);
    if (r == 0) {
      continue;
    } else if (r != -ENOENT && r != -ENODATA && r != -EINVAL) {
      // Not a problem of the fragment tree: give no repair command, and do
      // not return the code of a leaf with no readable fnode
      const object_t oid = InodeStore::get_object_name(ino, fg, "");
      std::cerr << "Root directory: cannot read the object " << oid.name
                << " of leaf " << fg << ": " << cpp_strerror(r) << std::endl;
      return r == -EUCLEAN ? -EIO : r;
    }
    if (r == -EINVAL) {
      corrupt = true;
    } else if (r == -ENOENT && leaf_missing) {
      *leaf_missing = true;
    }
    if (++bad > ROOT_CHECK_MAX_MESSAGES) {
      continue;
    }
    const object_t oid = InodeStore::get_object_name(ino, fg, "");
    std::cerr << "Root directory: the object " << oid.name << " of leaf " << fg
              << (r == -ENOENT ? " does not exist" :
                  r == -ENODATA ? " has no fnode" : " has a corrupt fnode")
              << "." << std::endl;
  }
  if (bad == 0) {
    dout(4) << "fragtree of the root " << tree
            << " agrees with the dirfrag objects" << dendl;
    return 0;
  }

  if (bad > ROOT_CHECK_MAX_MESSAGES) {
    std::cerr << "Root directory: " << (bad - ROOT_CHECK_MAX_MESSAGES)
              << " more leaves have no readable dirfrag object." << std::endl;
  }
  std::cerr << "Root directory: " << bad << " of " << leaves.size()
            << " leaves of fragment tree " << tree
            << " in " << inode_oid.name << " have no readable dirfrag object."
            << " Run 'cephfs-data-scan scan_frags' to repair the fragment"
            << " tree and the dirfrags of the root directory"
            << (corrupt ? " (use 'scan_frags --force-corrupt' to overwrite a"
                          " corrupt fnode)" : "")
            << "." << std::endl;
  return -EUCLEAN;
}

int MetadataDriver::check_roots(bool *result)
{
  int r;
  r = root_exists(CEPH_INO_ROOT, result);
  if (r != 0) {
    return r;
  }
  if (!*result) {
    return 0;
  }

  r = root_exists(MDS_INO_MDSDIR(0), result);
  if (r != 0) {
    return r;
  }
  if (!*result) {
    return 0;
  }

  return 0;
}

/**
 * Stages:
 *
 * SERIAL init
 *  0. Create root inodes if don't exist
 * PARALLEL scan_extents
 *  1. Size and mtime recovery: scan ALL objects, and update 0th
 *   objects with max size and max mtime seen.
 * PARALLEL scan_inodes
 *  2. Inode recovery: scan ONLY 0th objects, and inject metadata
 *   into dirfrag OMAPs, creating blank dirfrags as needed.  No stats
 *   or rstats at this stage.  Inodes without backtraces go into
 *   lost+found
 * TODO: SERIAL "recover stats"
 *  3. Dirfrag statistics: depth first traverse into metadata tree,
 *    rebuilding dir sizes.
 * TODO PARALLEL "clean up"
 *  4. Cleanup; go over all 0th objects (and dirfrags if we tagged
 *   anything onto them) and remove any of the xattrs that we
 *   used for accumulating.
 */


int parse_oid(const std::string &oid, uint64_t *inode_no, uint64_t *obj_id)
{
  if (oid.find(".") == std::string::npos || oid.find(".") == oid.size() - 1) {
    return -EINVAL;
  }

  std::string err;
  std::string inode_str = oid.substr(0, oid.find("."));
  *inode_no = strict_strtoll(inode_str.c_str(), 16, &err);
  if (!err.empty()) {
    return -EINVAL;
  }

  std::string pos_string = oid.substr(oid.find(".") + 1);
  *obj_id = strict_strtoll(pos_string.c_str(), 16, &err);
  if (!err.empty()) {
    return -EINVAL;
  }

  return 0;
}

std::string
DataScan::get_progress_operation_name(std::string_view op_name) const
{
  if (worker_m > 1) {
        return fmt::format("{} {}/{}", op_name, worker_n, worker_m);
  } else {
    return std::string(op_name);
  }
}

int DataScan::scan_extents()
{
  std::vector<librados::IoCtx *> data_ios;
  data_ios.push_back(&data_io);
  for (auto &extra_data_io : extra_data_ios) {
    data_ios.push_back(&extra_data_io);
  }

  uint64_t total_objects = get_pool_objects(data_ios);
  auto progress_tracker = std::make_unique<ProgressTracker>(get_progress_operation_name("scan_extents"));
  progress_tracker->set_enable_progress_update(true);
  progress_tracker->start(total_objects);

  for (auto ioctx : data_ios) {
    int r = forall_objects(*ioctx, false, [this, ioctx, &progress_tracker, &total_objects](
        std::string const &oid,
        uint64_t obj_name_ino,
        uint64_t obj_name_offset) -> int
    {
      // Read size
      uint64_t size;
      time_t mtime;
      int r = ioctx->stat(oid, &size, &mtime);
      dout(10) << "handling object " << obj_name_ino
	       << "." << obj_name_offset << dendl;
      if (r != 0) {
	dout(4) << "Cannot stat '" << oid << "': skipping" << dendl;
	return r;
      }
      int64_t obj_pool_id = data_io.get_id() != ioctx->get_id() ?
	ioctx->get_id() : -1;

      // I need to keep track of
      //  * The highest object ID seen
      //  * The size of the highest object ID seen
      //  * The largest object seen
      //  * The pool of the objects seen (if it is not the main data pool)
      //
      //  Given those things, I can later infer the object chunking
      //  size, the offset of the last object (chunk size * highest ID seen),
      //  the actual size (offset of last object + size of highest ID seen),
      //  and the layout pool id.
      //
      //  This logic doesn't take account of striping.
      r = ClsCephFSClient::accumulate_inode_metadata(
          data_io,
	  obj_name_ino,
	  obj_name_offset,
	  size,
	  obj_pool_id,
	  mtime);
      if (r < 0) {
	derr << "Failed to accumulate metadata data from '"
	     << oid << "': " << cpp_strerror(r) << dendl;
	return r;
      }

      progress_tracker->increment();
      uint64_t _total_objects = get_pool_objects({&data_io});
      if (_total_objects > total_objects) {
        progress_tracker->set_total(_total_objects);
        total_objects = _total_objects;
        }
      progress_tracker->display_progress();

      return r;
    });
    if (r < 0) {
      return r;
    }
  }
  return 0;
}

int DataScan::probe_filter(librados::IoCtx &ioctx)
{
  bufferlist filter_bl;
  ClsCephFSClient::build_tag_filter("test", &filter_bl);
  librados::ObjectCursor range_i;
  librados::ObjectCursor range_end;

  std::vector<librados::ObjectItem> tmp_result;
  librados::ObjectCursor tmp_next;
  int r = ioctx.object_list(ioctx.object_list_begin(), ioctx.object_list_end(),
                            1, filter_bl, &tmp_result, &tmp_next);

  return r >= 0;
}

int DataScan::forall_objects(
    librados::IoCtx &ioctx,
    bool untagged_only,
    std::function<int(std::string, uint64_t, uint64_t)> handler
    )
{
  librados::ObjectCursor range_i;
  librados::ObjectCursor range_end;
  ioctx.object_list_slice(
      ioctx.object_list_begin(), ioctx.object_list_end(), worker_n, worker_m,
      &range_i, &range_end);


  bufferlist filter_bl;

  bool legacy_filtering = false;
  if (untagged_only) {
    // probe to deal with older OSDs that don't support
    // the cephfs pgls filtering mode
    legacy_filtering = !probe_filter(ioctx);
    if (!legacy_filtering) {
      ClsCephFSClient::build_tag_filter(filter_tag, &filter_bl);
    }
  }

  int r = 0;
  while(range_i < range_end) {
    std::vector<librados::ObjectItem> result;
    int r = ioctx.object_list(range_i, range_end, 1,
                                filter_bl, &result, &range_i);
    if (r < 0) {
      derr << "Unexpected error listing objects: " << cpp_strerror(r) << dendl;
      return r;
    }

    for (const auto &i : result) {
      const std::string &oid = i.oid;
      uint64_t obj_name_ino = 0;
      uint64_t obj_name_offset = 0;
      r = parse_oid(oid, &obj_name_ino, &obj_name_offset);
      if (r != 0) {
        dout(4) << "Bad object name '" << oid << "', skipping" << dendl;
        continue;
      }

      if (untagged_only && legacy_filtering) {
        dout(20) << "Applying filter to " << oid << dendl;

        // We are only interested in 0th objects during this phase: we touched
        // the other objects during scan_extents
        if (obj_name_offset != 0) {
          dout(20) << "Non-zeroth object" << dendl;
          continue;
        }

        bufferlist scrub_tag_bl;
        int r = ioctx.getxattr(oid, "scrub_tag", scrub_tag_bl);
        if (r >= 0) {
          std::string read_tag;
          auto q = scrub_tag_bl.cbegin();
          try {
            decode(read_tag, q);
            if (read_tag == filter_tag) {
              dout(20) << "skipping " << oid << " because it has the filter_tag"
                       << dendl;
              continue;
            }
          } catch (const buffer::error &err) {
          }
          dout(20) << "read non-matching tag '" << read_tag << "'" << dendl;
        } else {
          dout(20) << "no tag read (" << r << ")" << dendl;
        }

      } else if (untagged_only) {
        ceph_assert(obj_name_offset == 0);
        dout(20) << "OSD matched oid " << oid << dendl;
      }

      int this_oid_r = handler(oid, obj_name_ino, obj_name_offset);
      if (r == 0 && this_oid_r < 0) {
        r = this_oid_r;
      }
    }
  }

  return r;
}

uint64_t
DataScan::get_pool_objects(const std::vector<librados::IoCtx*>& data_ios)
{
  uint64_t total = 0;
  std::list<std::string> pool_names;

  for (auto ioctx : data_ios) {
    if (!ioctx)
      continue;
    pool_names.push_back(ioctx->get_pool_name());
  }

  librados::stats_map stats;
  int ret = rados.get_pool_stats(pool_names, stats);
  if (ret < 0) {
    dout(1) << "Failed to get pool stats: " << cpp_strerror(ret) << dendl;
    return 0;
  }

  for (const auto& stat : stats) {
    dout(20) << "Pool " << stat.first << " has " << stat.second.num_objects
             << " objects" << dendl;
    total += stat.second.num_objects;
  }

  if (worker_m > 1) {
    // For multi-worker scenarios, estimate this worker's share
    // Each worker processes roughly 1/m of the total objects
    uint64_t estimated_worker_objects = total / worker_m;
    dout(4) << "Worker " << worker_n << "/" << worker_m
            << " estimated to process ~" << estimated_worker_objects
            << " objects (out of " << total << " total)" << dendl;
    return estimated_worker_objects;
  }

  dout(4) << "Single worker processing " << total << " objects" << dendl;
  return total;
}

uint64_t
DataScan::get_metadata_pool_objects(
    librados::IoCtx& metadata_io,
    bool worker_sliced)
{
  uint64_t total = 0;
  std::list<std::string> pool_names;
  pool_names.push_back(metadata_io.get_pool_name());

  librados::stats_map stats;
  int ret = rados.get_pool_stats(pool_names, stats);
  if (ret < 0) {
    dout(1) << "Failed to get metadata pool stats: " << cpp_strerror(ret)
            << dendl;
    return 0;
  }

  for (const auto& stat : stats) {
    dout(20) << "Metadata pool " << stat.first << " has "
             << stat.second.num_objects << " objects" << dendl;
    total += stat.second.num_objects;
  }

  if (worker_sliced && worker_m > 1) {
    // For operations that use forall_objects() with worker slicing
    uint64_t estimated_worker_objects = total / worker_m;
    dout(4) << "Worker " << worker_n << "/" << worker_m
            << " estimated to process ~" << estimated_worker_objects
            << " metadata objects (out of " << total << " total, worker-sliced)"
            << dendl;
    return estimated_worker_objects;
  } else {
    // For operations that process ALL metadata objects in each worker (like scan_links)
    dout(4) << "Worker " << worker_n << "/" << worker_m << " processing all "
            << total << " metadata objects (no worker slicing)" << dendl;
    return total;
  }
}

int DataScan::scan_inodes()
{
  bool roots_present;
  int r = driver->check_roots(&roots_present);
  if (r != 0) {
    derr << "Unexpected error checking roots: '"
      << cpp_strerror(r) << "'" << dendl;
    return r;
  }

  if (!roots_present) {
    std::cerr << "Some or all system inodes are absent.  Run 'init' from "
      "one node before running 'scan_inodes'" << std::endl;
    return -EIO;
  }

  // An injection into the root directory uses the fragment tree in the
  // inode object of the root. If that fragment tree is older than the
  // dirfrag objects, the injected dentries go into dirfrags that the MDS
  // does not read, or into no dirfrag. Stop before any injection.
  r = driver->check_root_fragtree();
  if (r == -EINVAL || r == -EUCLEAN) {
    std::cerr << "scan_inodes: the root directory is not ready for"
              << " injections. Repair it, then run 'scan_inodes' again."
              << " No entry was injected." << std::endl;
    // -EUCLEAN gives the exit status 139, which a shell also shows for a
    // death by SIGSEGV
    return r == -EUCLEAN ? -EIO : r;
  } else if (r < 0) {
    std::cerr << "scan_inodes: cannot examine the root directory ("
              << cpp_strerror(r) << "). No entry was injected." << std::endl;
    return r;
  }

  uint64_t total_objects = get_pool_objects({&data_io});
  auto progress_tracker = std::make_unique<ProgressTracker>(get_progress_operation_name("scan_inodes"));
  progress_tracker->set_enable_progress_update(true);
  progress_tracker->start(total_objects);

  r = forall_objects(
      data_io, true,
      [this, &progress_tracker, &total_objects](
          std::string const& oid, uint64_t obj_name_ino,
          uint64_t obj_name_offset) -> int {
        int r = 0;

        dout(10) << "handling object " << std::hex << obj_name_ino << "."
                 << obj_name_offset << std::dec << dendl;

        AccumulateResult accum_res;
        inode_backtrace_t backtrace;
        file_layout_t loaded_layout = file_layout_t::get_default();
        std::string symlink;
        r = ClsCephFSClient::fetch_inode_accumulate_result(
            data_io, oid, &backtrace, &loaded_layout, &symlink,
            &accum_res);

        if (r == -EINVAL) {
          dout(4) << "Accumulated metadata missing from '" << oid
                  << ", did you run scan_extents?" << dendl;
          return r;
        } else if (r < 0) {
          dout(4) << "Unexpected error loading accumulated metadata from '"
                  << oid << "': " << cpp_strerror(r) << dendl;
          // FIXME: this creates situation where if a client has a corrupt
          // backtrace/layout, we will fail to inject it.  We should (optionally)
          // proceed if the backtrace/layout is corrupt but we have valid
          // accumulated metadata.
          return r;
        }

        const time_t file_mtime = accum_res.max_mtime;
        uint64_t file_size = 0;
        bool have_backtrace = !(backtrace.ancestors.empty());

        // This is the layout we will use for injection, populated either
        // from loaded_layout or from best guesses
        file_layout_t guessed_layout;
        if (accum_res.obj_pool_id == -1) {
          guessed_layout.pool_id = data_pool_id;
        } else {
          guessed_layout.pool_id = accum_res.obj_pool_id;

          librados::IoCtx ioctx;
          r = librados::Rados(data_io).ioctx_create2(
              guessed_layout.pool_id, ioctx);
          if (r != 0) {
            derr << "Unexpected error opening file data pool id="
                 << guessed_layout.pool_id << ": " << cpp_strerror(r) << dendl;
            return r;
          }

          bufferlist bl;
          int r = ioctx.getxattr(oid, "layout", bl);
          if (r < 0) {
            if (r != -ENODATA) {
              derr << "Unexpected error reading layout for " << oid << ": "
                   << cpp_strerror(r) << dendl;
              return r;
            }
          } else {
            try {
              auto q = bl.cbegin();
              decode(loaded_layout, q);
            } catch (ceph::buffer::error& e) {
              derr << "Unexpected error decoding layout for " << oid << dendl;
              return -EINVAL;
            }
          }
        }

        // Calculate file_size, guess the layout
        if (accum_res.ceiling_obj_index > 0) {
          uint32_t chunk_size = file_layout_t::get_default().object_size;
          // When there are multiple objects, the largest object probably
          // indicates the chunk size.  But not necessarily, because files
          // can be sparse.  Only make this assumption if size seen
          // is a power of two, as chunk sizes typically are.
          if ((accum_res.max_obj_size & (accum_res.max_obj_size - 1)) == 0) {
            chunk_size = accum_res.max_obj_size;
          }

          if (loaded_layout.pool_id == -1) {
            // If no stashed layout was found, guess it
            guessed_layout.object_size = chunk_size;
            guessed_layout.stripe_unit = chunk_size;
            guessed_layout.stripe_count = 1;
          } else if (
              !loaded_layout.is_valid() ||
              loaded_layout.object_size < accum_res.max_obj_size) {
            // If the max size seen exceeds what the stashed layout claims, then
            // disbelieve it.  Guess instead.  Same for invalid layouts on disk.
            dout(4) << "bogus xattr layout on 0x" << std::hex << obj_name_ino
                    << std::dec << ", ignoring in favour of best guess"
                    << dendl;
            guessed_layout.object_size = chunk_size;
            guessed_layout.stripe_unit = chunk_size;
            guessed_layout.stripe_count = 1;
          } else {
            // We have a stashed layout that we can't disprove, so apply it
            guessed_layout = loaded_layout;
            dout(20) << "loaded layout from xattr:"
                     << " pi: " << guessed_layout.pool_id
                     << " os: " << guessed_layout.object_size
                     << " sc: " << guessed_layout.stripe_count
                     << " su: " << guessed_layout.stripe_unit << dendl;
            // User might have transplanted files from a pool with a different
            // ID, so if the pool from loaded_layout is not found in the list of
            // the data pools, we'll force the injected layout to point to the
            // pool we read from.
            auto& fs = fsmap->get_filesystem(fscid);
            if (!fs.get_mds_map().is_data_pool(guessed_layout.pool_id)) {
              dout(20) << "overwriting layout pool_id " << data_pool_id
                       << dendl;
              guessed_layout.pool_id = data_pool_id;
            }
          }

          if (guessed_layout.stripe_count == 1) {
            // Unstriped file: simple chunking
            file_size = guessed_layout.object_size *
                            accum_res.ceiling_obj_index +
                        accum_res.ceiling_obj_size;
          } else {
            // Striped file: need to examine the last stripe_count objects
            // in the file to determine the size.

            librados::IoCtx ioctx;
            if (guessed_layout.pool_id == data_io.get_id()) {
              ioctx.dup(data_io);
            } else {
              r = librados::Rados(data_io).ioctx_create2(
                  guessed_layout.pool_id, ioctx);
              if (r != 0) {
                derr << "Unexpected error opening file data pool id="
                     << guessed_layout.pool_id << ": " << cpp_strerror(r)
                     << dendl;
                return r;
              }
            }

            // How many complete (i.e. not last stripe) objects?
            uint64_t complete_objs = 0;
            if (accum_res.ceiling_obj_index > guessed_layout.stripe_count - 1) {
              complete_objs = (accum_res.ceiling_obj_index /
                               guessed_layout.stripe_count) *
                              guessed_layout.stripe_count;
            } else {
              complete_objs = 0;
            }

            // How many potentially-short objects (i.e. last stripe set) objects?
            uint64_t partial_objs = accum_res.ceiling_obj_index + 1 -
                                    complete_objs;

            dout(10) << "calculating striped size from complete objs: "
                     << complete_objs << ", partial objs: " << partial_objs
                     << dendl;

            // Maximum amount of data that may be in the incomplete objects
            uint64_t incomplete_size = 0;

            // For each short object, calculate the max file size within it
            // and accumulate the maximum
            for (uint64_t i = complete_objs; i < complete_objs + partial_objs;
                 ++i) {
              char buf[60];
              snprintf(
                  buf, sizeof(buf), "%llx.%08llx",
                  (long long unsigned)obj_name_ino, (long long unsigned)i);

              uint64_t osize(0);
              time_t omtime(0);
              r = ioctx.stat(std::string(buf), &osize, &omtime);
              if (r == 0) {
                if (osize > 0) {
                  // Upper bound within this object
                  uint64_t upper_size =
                      (osize - 1) / guessed_layout.stripe_unit *
                          (guessed_layout.stripe_unit *
                           guessed_layout.stripe_count) +
                      (i % guessed_layout.stripe_count) *
                          guessed_layout.stripe_unit +
                      (osize - 1) % guessed_layout.stripe_unit + 1;
                  incomplete_size = std::max(incomplete_size, upper_size);
                }
              } else if (r == -ENOENT) {
                // Absent object, treat as size 0 and ignore.
              } else {
                // Unexpected error, carry r to outer scope for handling.
                break;
              }
            }
            if (r != 0 && r != -ENOENT) {
              derr << "Unexpected error checking size of ino 0x" << std::hex
                   << obj_name_ino << std::dec << ": " << cpp_strerror(r)
                   << dendl;
              return r;
            }
            file_size = complete_objs * guessed_layout.object_size +
                        incomplete_size;
          }
        } else {
          file_size = accum_res.ceiling_obj_size;
          if (loaded_layout.pool_id < 0 ||
              loaded_layout.object_size < accum_res.max_obj_size) {
            // No layout loaded, or inconsistent layout, use default
            guessed_layout = file_layout_t::get_default();
            guessed_layout.pool_id = accum_res.obj_pool_id != -1
                                         ? accum_res.obj_pool_id
                                         : data_pool_id;
          } else {
            guessed_layout = loaded_layout;
          }
        }

        // Santity checking backtrace ino against object name
        if (have_backtrace && backtrace.ino != obj_name_ino) {
          dout(4) << "Backtrace ino 0x" << std::hex << backtrace.ino
                  << " doesn't match object name ino 0x" << obj_name_ino
                  << std::dec << dendl;
          have_backtrace = false;
        }

        InodeStore dentry;
        build_file_dentry(
          obj_name_ino, file_size, file_mtime, guessed_layout, &dentry, symlink);

        // Inject inode to the metadata pool
        if (have_backtrace) {
          inode_backpointer_t root_bp = *(backtrace.ancestors.rbegin());
          if (MDS_INO_IS_MDSDIR(root_bp.dirino)) {
            /* Special case for strays: even if we have a good backtrace,
         * don't put it in the stray dir, because while that would technically
         * give it linkage it would still be invisible to the user */
            r = driver->inject_lost_and_found(obj_name_ino, dentry);
            if (r < 0) {
              dout(4) << "Error injecting 0x" << std::hex << backtrace.ino
                      << std::dec << " into lost+found: " << cpp_strerror(r)
                      << dendl;
              if (r == -EINVAL) {
                dout(4) << "Use --force-corrupt to overwrite structures that "
                           "appear to be corrupt"
                        << dendl;
              }
            }
          } else {
            /* Happy case: we will inject a named dentry for this inode */
            r = driver->inject_with_backtrace(backtrace, dentry);
            if (r < 0) {
              dout(4) << "Error injecting 0x" << std::hex << backtrace.ino
                      << std::dec << " with backtrace: " << cpp_strerror(r)
                      << dendl;
              if (r == -EINVAL) {
                dout(4) << "Use --force-corrupt to overwrite structures that "
                           "appear to be corrupt"
                        << dendl;
              }
            }
          }
        } else {
          /* Backtrace-less case: we will inject a lost+found dentry */
          r = driver->inject_lost_and_found(obj_name_ino, dentry);
          if (r < 0) {
            dout(4) << "Error injecting 0x" << std::hex << obj_name_ino
                    << std::dec << " into lost+found: " << cpp_strerror(r)
                    << dendl;
            if (r == -EINVAL) {
              dout(4) << "Use --force-corrupt to overwrite structures that "
                         "appear to be corrupt"
                      << dendl;
            }
          }
        }

        progress_tracker->increment();
        uint64_t _total_objects = get_pool_objects({&data_io});
        if (_total_objects > total_objects) {
          progress_tracker->set_total(_total_objects);
          total_objects = _total_objects;
        }
        progress_tracker->display_progress();

        return r;
      });
  return r;
}

int DataScan::cleanup()
{
  uint64_t total_objects = get_pool_objects({&data_io});
  auto progress_tracker = std::make_unique<ProgressTracker>(get_progress_operation_name("scan_cleanup"));
  progress_tracker->set_enable_progress_update(true);
  progress_tracker->start(total_objects);

  // We are looking for only zeroth object
  return forall_objects(
      data_io, true,
      [this, &progress_tracker, &total_objects](
          std::string const& oid, uint64_t obj_name_ino,
          uint64_t obj_name_offset) -> int {
        int r = ClsCephFSClient::delete_inode_accumulate_result(data_io, oid);
        if (r < 0) {
          dout(4) << "Error deleting accumulated metadata from '" << oid
                  << "': " << cpp_strerror(r) << dendl;
        }

        progress_tracker->increment();
        uint64_t _total_objects = get_pool_objects({&data_io});
        if (_total_objects > total_objects) {
          progress_tracker->set_total(_total_objects);
          total_objects = _total_objects;
        }
        progress_tracker->display_progress();

        return r;
      });
}

bool DataScan::valid_ino(inodeno_t ino) const
{
  return (ino >= inodeno_t((1ull << 40)))
    || (MDS_INO_IS_STRAY(ino))
    || (MDS_INO_IS_MDSDIR(ino))
    || ino == CEPH_INO_ROOT
    || ino == CEPH_INO_CEPH
    || ino == CEPH_INO_LOST_AND_FOUND;
}

namespace {
// SnapServer does not give its snapshots: scan_links reads them here
class ScanLinksSnapServer : public SnapServer {
public:
  const std::map<snapid_t, SnapInfo> &get_snaps() const { return snaps; }
};
} // namespace

int DataScan::scan_links()
{
  MetadataDriver* metadata_driver = dynamic_cast<MetadataDriver*>(driver);
  if (!metadata_driver) {
    derr << "Unexpected --output-dir option for scan_links" << dendl;
    return -EINVAL;
  }

  // A dirfrag object of the root directory that is not a leaf of the
  // fragment tree of the root holds no dentries that the MDS reads: for
  // example the object 1.00000000 after a split, into which
  // "cephfs-journal-tool event recover_dentries" can write the dentries
  // of old journal events. A dentry there can have the same inode and
  // version as the live dentry in a leaf. Then the rule for duplicate
  // primary dentries below can keep the old dentry and remove the live
  // one. Ignore such objects, and do not change them.
  //
  // If the fragment tree in the inode object of the root is older than
  // the dirfrag objects, the live dentries can be in objects that are not
  // leaves of that tree. Then the remote dentries to their inodes, and
  // their snapshots, look lost. Stop before any change if a leaf of the
  // tree has no readable fnode: "scan_frags" repairs the tree first. If
  // the object of a leaf is lost, only "scan_inodes" recovers the primary
  // dentries of that object: without them, this command removes the
  // remote dentries to their inodes.
  fragtree_t root_tree;
  bool have_root_tree = false;
  {
    InodeStore root;
    int r = read_base_inode(CEPH_INO_ROOT, &root);
    if (r == 0) {
      bool leaf_missing = false;
      r = check_root_leaves(root.dirfragtree, &leaf_missing);
      if (r < 0) {
        if (r == -EUCLEAN && leaf_missing) {
          std::cerr << "scan_links: the fragment tree of the root directory"
                    << " does not agree with its dirfrag objects, and the"
                    << " object of a leaf does not exist. If that object is"
                    << " lost, only 'scan_extents' and 'scan_inodes' recover"
                    << " its entries: run 'cephfs-data-scan scan_frags', then"
                    << " 'scan_extents' and 'scan_inodes', then 'scan_links'"
                    << " again. Nothing was changed." << std::endl;
        } else if (r == -EUCLEAN) {
          std::cerr << "scan_links: the fragment tree of the root directory"
                    << " does not agree with its dirfrag objects. Repair it,"
                    << " then run 'scan_links' again. Nothing was changed."
                    << std::endl;
        } else {
          std::cerr << "scan_links: cannot examine the root directory ("
                    << cpp_strerror(r) << "). Nothing was changed."
                    << std::endl;
        }
        // -EUCLEAN gives the exit status 139, which a shell also shows for
        // a death by SIGSEGV
        return r == -EUCLEAN ? -EIO : r;
      }
      root_tree = root.dirfragtree;
      have_root_tree = true;
      dout(10) << "fragment tree of the root: " << std::as_const(root_tree)
               << dendl;
    } else if (r != -ENOENT && r != -EINVAL) {
      // A read error: the inode object can be intact. Do not examine each
      // dirfrag object as a leaf. Return -EUCLEAN as -EIO, as above.
      std::cerr << "scan_links: cannot examine the root directory ("
                << cpp_strerror(r) << "). Nothing was changed." << std::endl;
      return r == -EUCLEAN ? -EIO : r;
    } else {
      // The inode object is missing or does not decode
      const object_t oid =
        InodeStore::get_object_name(CEPH_INO_ROOT, frag_t(), ".inode");
      std::cerr << "scan_links: cannot read the inode object " << oid.name
                << " of the root directory (" << cpp_strerror(r) << ")."
                << " The fragment tree of the root directory is not known:"
                << " each dirfrag object of the root directory is examined."
                << std::endl;
    }
  }

  // Initialize progress tracking
  // We'll estimate total objects in metadata pool for progress tracking
  // scan_links processes ALL metadata objects in each worker (no slicing)
  uint64_t total_objects = get_metadata_pool_objects(metadata_io, false);

  auto progress_tracker = std::make_unique<ProgressTracker>(get_progress_operation_name("scan_links"));
  progress_tracker->set_enable_progress_update(true);
  // Since scan_links processes each object twice (SCAN_INOS + CHECK_LINK phases),
  // we'll track total iterations as 2 * object_count
  progress_tracker->start(total_objects * 2);

  interval_set<uint64_t> used_inos;
  map<inodeno_t, int> remote_links;
  map<snapid_t, SnapInfo> snaps;
  snapid_t last_snap = 1;
  snapid_t snaprealm_v2_since = 2;

  struct link_info_t {
    inodeno_t dirino;
    frag_t frag;
    string name;
    version_t version;
    int nlink;
    bool is_dir;
    map<snapid_t, SnapInfo> snaps;

    link_info_t() :
      version(0), nlink(0), is_dir(false)
    {}

    link_info_t(
        inodeno_t di,
        frag_t df,
        const string& n,
        const CInode::inode_const_ptr& i) :
      dirino(di),
      frag(df),
      name(n),
      version(i->version),
      nlink(i->nlink),
      is_dir(S_IFDIR & i->mode)
    {}

    dirfrag_t
    dirfrag() const
    {
      return dirfrag_t(dirino, frag);
    }

    void
    print(std::ostream& os) const
    {
      os << "link_info_t(diri=" << dirino << "." << frag << " name=" << name
         << " v=" << version << " l=" << nlink << ")";
    }

    bool
    operator==(const link_info_t& o) const
    {
      return dirino == o.dirino && frag == o.frag && name == o.name;
    }
  };

  map<inodeno_t, list<link_info_t>> dup_primaries;
  map<inodeno_t, link_info_t> bad_nlink_inos;
  multimap<inodeno_t, link_info_t> injected_inos;

  map<dirfrag_t, set<string>> to_remove;

  // Track inodes that are in stray directories with nlink == 0.
  // Remote dentries pointing to these inodes are stale leftover
  // hardlinks that were not cleaned up before an MDS crash; they
  // must be removed so the MDS can start without hitting the
  // _eval_stray_remote nlink >= 1 assertion.
  std::set<inodeno_t> stale_stray_inodes;

  // The dirfrag objects of the root that are not leaves can hold live
  // dentries too: the fragment tree of the root can be older than the
  // dirfrag objects, also when each leaf has a readable fnode (for
  // example after a merge, if the MDS did not remove the objects of the
  // old leaves). Do not use these dentries in the rule for duplicate
  // primary dentries, and change nothing in these objects. But keep a
  // remote dentry to an inode of these objects, keep the inode numbers
  // and the snapshots of these objects in the tables, and do not lower a
  // link count below the count with the remote dentries of these objects.
  interval_set<uint64_t> not_leaf_inos;
  map<snapid_t, SnapInfo> not_leaf_snaps;
  // The number of remote dentries to each inode in these objects
  map<inodeno_t, int> not_leaf_remote_links;
  // True if a dentry in these objects does not decode
  bool not_leaf_bad_dentry = false;
  // The dentry can be the only primary dentry of an inode
  auto not_leaf_bad = [&](const std::string &oid, const std::string &dname,
                          const std::string &reason) {
    std::cerr << "scan_links: cannot decode the dentry " << dname
              << " in the object " << oid << ", which is not a leaf of"
              << " the fragment tree of the root directory (" << reason
              << "). Remote dentries with no primary dentry are kept."
              << std::endl;
    not_leaf_bad_dentry = true;
  };
  auto scan_not_leaf = [&](const std::string &oid,
                           const std::map<std::string, bufferlist> &items) {
    for (const auto &[key, bl] : items) {
      string dname;
      snapid_t last;
      dentry_key_t::decode_helper(key, dname, last);
      if (last != CEPH_NOSNAP) {
        if (last > last_snap)
          last_snap = last;
        continue;
      }
      try {
        auto q = bl.cbegin();
        snapid_t dnfirst;
        decode(dnfirst, q);
        if (dnfirst <= CEPH_MAXSNAP && dnfirst - 1 > last_snap)
          last_snap = dnfirst - 1;
        char dentry_type;
        decode(dentry_type, q);
        if (dentry_type == 'L' || dentry_type == 'l') {
          inodeno_t ino;
          unsigned char d_type;
          mempool::mds_co::string alternate_name;
          CDentry::decode_remote(dentry_type, ino, d_type, alternate_name, q);
          not_leaf_remote_links[ino]++;
          continue;
        } else if (dentry_type != 'I' && dentry_type != 'i') {
          not_leaf_bad(oid, dname,
                       fmt::format("unknown dentry type {:#x}",
                                   static_cast<unsigned char>(dentry_type)));
          continue;
        }
        InodeStore inode;
        if (dentry_type == 'i') {
          mempool::mds_co::string alternate_name;
          DECODE_START(2, q);
          if (struct_v >= 2)
            decode(alternate_name, q);
          inode.decode(q);
          DECODE_FINISH(q);
        } else {
          inode.decode_bare(q);
        }
        const inodeno_t ino = inode.inode->ino;
        if (!not_leaf_inos.contains(ino, 1))
          not_leaf_inos.insert(ino);
        if (inode.snap_blob.length()) {
          sr_t srnode;
          auto p = inode.snap_blob.cbegin();
          decode(srnode, p);
          for (const auto &[snapid, info] : srnode.snaps) {
            if (info.ino == ino && info.snapid == snapid)
              not_leaf_snaps.emplace(snapid, info);
          }
          if (!srnode.past_parents.empty()) {
            snapid_t last = srnode.past_parents.rbegin()->first;
            if (last + 1 > snaprealm_v2_since)
              snaprealm_v2_since = last + 1;
          }
        }
        if (inode.old_inodes && !inode.old_inodes->empty()) {
          auto _last_snap = inode.old_inodes->rbegin()->first;
          if (_last_snap > last_snap)
            last_snap = _last_snap;
        }
      } catch (const buffer::error &err) {
        not_leaf_bad(oid, dname, err.what());
      }
    }
  };

  // Return the link count to write for the inode `ino` with `nlink`
  // dentries in the leaves and the link count `has`, or -1 if `has` can
  // stay. A remote dentry in a dirfrag object of the root that is not a
  // leaf can be live: never write a link count below the count with these
  // dentries. A link count that is too high only keeps a stray inode, but
  // a link count that is too low can lose data. If a dentry in these
  // objects does not decode, it can be a remote dentry too: then lower no
  // link count.
  bool high_nlink_kept = false;
  auto nlink_to_write = [&](inodeno_t ino, int nlink, int has) {
    auto it = not_leaf_remote_links.find(ino);
    const int max_nlink =
      nlink + (it == not_leaf_remote_links.end() ? 0 : it->second);
    if (has >= nlink && has <= max_nlink) {
      return -1;
    }
    if (has > max_nlink && not_leaf_bad_dentry) {
      dout(4) << "keeping link count " << has << " of " << ino
              << ", expected " << max_nlink << dendl;
      if (!high_nlink_kept) {
        std::cerr << "scan_links: a dentry in a dirfrag object of the root"
                  << " directory that is not a leaf does not decode. Link"
                  << " counts that are too high are not lowered in this run"
                  << " (for example ino " << ino << ": link count " << has
                  << ", expected " << max_nlink << ")." << std::endl;
        high_nlink_kept = true;
      }
      return -1;
    }
    return max_nlink;
  };

  enum {
    SCAN_INOS = 1,
    CHECK_LINK,
  };

  for (int step = SCAN_INOS; step <= CHECK_LINK; step++) {
    const librados::NObjectIterator it_end = metadata_io.nobjects_end();
    for (auto it = metadata_io.nobjects_begin(); it != it_end; ++it) {
      const std::string oid = it->get_oid();

      dout(10) << "step " << step << ": handling object " << oid << dendl;

      uint64_t dir_ino = 0;
      uint64_t frag_id = 0;
      int r = parse_oid(oid, &dir_ino, &frag_id);
      if (r == -EINVAL) {
        dout(10) << "Not a dirfrag: '" << oid << "'" << dendl;
        continue;
      } else {
        // parse_oid can only do 0 or -EINVAL
        ceph_assert(r == 0);
      }

      if (!valid_ino(dir_ino)) {
        dout(10) << "Not a dirfrag (invalid ino): '" << oid << "'" << dendl;
        continue;
      }

      // See above: the first step reads a dirfrag object of the root that
      // is not a leaf, the second step skips it
      const bool not_leaf = dir_ino == CEPH_INO_ROOT && have_root_tree &&
                            !root_tree.is_leaf(frag_t(frag_id));
      if (not_leaf && step == CHECK_LINK) {
        continue;
      }

      std::map<std::string, bufferlist> items;
      r = metadata_io.omap_get_vals(oid, "", (uint64_t)-1, &items);
      if (r < 0) {
        derr << "Error getting omap from '" << oid << "': " << cpp_strerror(r)
             << dendl;
        return r;
      }

      if (not_leaf) {
        if (!items.empty()) {
          std::cerr << "scan_links: ignoring the object " << oid << " with "
                    << items.size() << " dentries: dirfrag "
                    << frag_t(frag_id) << " is not a leaf of the fragment"
                    << " tree " << std::as_const(root_tree)
                    << " of the root directory."
                    << std::endl;
        }
        scan_not_leaf(oid, items);
        continue;
      }

      for (auto& p : items) {
        auto q = p.second.cbegin();
        string dname;
        snapid_t last;
        dentry_key_t::decode_helper(p.first, dname, last);

        if (last != CEPH_NOSNAP) {
          if (last > last_snap)
            last_snap = last;
          continue;
        }

        try {
          snapid_t dnfirst;
          decode(dnfirst, q);
          if (dnfirst == CEPH_NOSNAP) {
            dout(20) << "injected ino detected" << dendl;
          } else if (dnfirst <= CEPH_MAXSNAP) {
            if (dnfirst - 1 > last_snap)
              last_snap = dnfirst - 1;
          }
          char dentry_type;
          decode(dentry_type, q);
          mempool::mds_co::string alternate_name;
          if (dentry_type == 'I' || dentry_type == 'i') {
            InodeStore inode;
            if (dentry_type == 'i') {
              DECODE_START(2, q);
              if (struct_v >= 2)
                decode(alternate_name, q);
              inode.decode(q);
              DECODE_FINISH(q);
            } else {
              inode.decode_bare(q);
            }

            inodeno_t ino = inode.inode->ino;

	    if (step == SCAN_INOS) {
	      // Record inodes that are in stray dirs with nlink <= 0.
	      // Remote dentries pointing to these inodes are stale and
	      // will be cleaned up during the CHECK_LINK step.
	      if (MDS_INO_IS_STRAY(dir_ino) && inode.inode->nlink <= 0)
		stale_stray_inodes.insert(ino);
	      if (used_inos.contains(ino, 1)) {
		dup_primaries.emplace(
                  std::piecewise_construct, std::forward_as_tuple(ino),
                  std::forward_as_tuple());
	      } else {
		used_inos.insert(ino);
	      }
	    } else if (step == CHECK_LINK) {
	      sr_t srnode;
	      if (inode.snap_blob.length()) {
		auto p = inode.snap_blob.cbegin();
		decode(srnode, p);
		for (auto it = srnode.snaps.begin();
		     it != srnode.snaps.end(); ) {
		  if (it->second.ino != ino ||
		      it->second.snapid != it->first) {
		    srnode.snaps.erase(it++);
		  } else {
		    ++it;
		  }
		}
		if (!srnode.past_parents.empty()) {
		  snapid_t last = srnode.past_parents.rbegin()->first;
		  if (last + 1 > snaprealm_v2_since)
		    snaprealm_v2_since = last + 1;
		}
	      }
	      if (inode.old_inodes && !inode.old_inodes->empty()) {
		auto _last_snap = inode.old_inodes->rbegin()->first;
		if (_last_snap > last_snap)
		  last_snap = _last_snap;
	      }
	      auto q = dup_primaries.find(ino);
	      if (q != dup_primaries.end()) {
		q->second.push_back(link_info_t(dir_ino, frag_id, dname, inode.inode));
		q->second.back().snaps.swap(srnode.snaps);
	      } else {
		int nlink = 0;
		auto r = remote_links.find(ino);
		if (r != remote_links.end())
		  nlink = r->second;
		if (!MDS_INO_IS_STRAY(dir_ino))
		  nlink++;
		nlink = nlink_to_write(ino, nlink, inode.inode->nlink);
		if (nlink >= 0) {
		  derr << "Bad nlink on " << ino << " expected " << nlink
		       << " has " << inode.inode->nlink << dendl;
		  bad_nlink_inos[ino] = link_info_t(dir_ino, frag_id, dname, inode.inode);
		  bad_nlink_inos[ino].nlink = nlink;
		}
		snaps.insert(make_move_iterator(begin(srnode.snaps)),
			     make_move_iterator(end(srnode.snaps)));
	      }
	      if (dnfirst == CEPH_NOSNAP) {
                injected_inos.insert({ino, link_info_t(dir_ino, frag_id, dname, inode.inode)});
                dout(20) << "adding " << ino << " for future processing to fix dnfirst" << dendl;
              }
            } else if (step == CHECK_LINK) {
              sr_t srnode;
              if (inode.snap_blob.length()) {
                auto p = inode.snap_blob.cbegin();
                decode(srnode, p);
                for (auto it = srnode.snaps.begin(); it != srnode.snaps.end();) {
                  if (it->second.ino != ino || it->second.snapid != it->first) {
                    srnode.snaps.erase(it++);
                  } else {
                    ++it;
                  }
                }
                if (!srnode.past_parents.empty()) {
                  snapid_t last = srnode.past_parents.rbegin()->first;
                  if (last + 1 > snaprealm_v2_since)
                    snaprealm_v2_since = last + 1;
                }
              }
              if (inode.old_inodes && !inode.old_inodes->empty()) {
                auto _last_snap = inode.old_inodes->rbegin()->first;
                if (_last_snap > last_snap)
                  last_snap = _last_snap;
              }
              auto q = dup_primaries.find(ino);
              if (q != dup_primaries.end()) {
                q->second.push_back(
                    link_info_t(dir_ino, frag_id, dname, inode.inode));
                q->second.back().snaps.swap(srnode.snaps);
              } else {
                int nlink = 0;
                auto r = remote_links.find(ino);
                if (r != remote_links.end())
                  nlink = r->second;
                if (!MDS_INO_IS_STRAY(dir_ino))
                  nlink++;

                if (inode.inode->nlink != nlink) {
                  derr << "Bad nlink on " << ino << " expected " << nlink
                       << " has " << inode.inode->nlink << dendl;
                  bad_nlink_inos[ino] =
                      link_info_t(dir_ino, frag_id, dname, inode.inode);
                  bad_nlink_inos[ino].nlink = nlink;
                }
                snaps.insert(
                    make_move_iterator(begin(srnode.snaps)),
                    make_move_iterator(end(srnode.snaps)));
              }
              if (dnfirst == CEPH_NOSNAP) {
                injected_inos.insert(
                    {ino, link_info_t(dir_ino, frag_id, dname, inode.inode)});
                dout(20) << "adding " << ino
                         << " for future processing to fix dnfirst" << dendl;
              }
            }
          } else if (
              dentry_type == 'L' || dentry_type == 'l') {
            inodeno_t ino;
            unsigned char d_type;
            CDentry::decode_remote(
                dentry_type, ino, d_type, alternate_name, q);

            if (step == SCAN_INOS) {
              remote_links[ino]++;
            } else if (step == CHECK_LINK) {
              if (!used_inos.contains(ino, 1) &&
                  not_leaf_inos.contains(ino, 1)) {
                derr << "Remote link dentry 0x" << std::hex << dir_ino
                     << std::dec << "/" << dname << ": the primary dentry of"
                     << " ino " << ino << " is only in a dirfrag object of"
                     << " the root directory that is not a leaf. Keeping the"
                     << " remote dentry." << dendl;
              } else if (!used_inos.contains(ino, 1) && not_leaf_bad_dentry) {
                derr << "Remote link dentry 0x" << std::hex << dir_ino
                     << std::dec << "/" << dname << ": no primary dentry of"
                     << " ino " << ino << " was found, but a dentry in a"
                     << " dirfrag object of the root directory that is not a"
                     << " leaf does not decode. Keeping the remote dentry."
                     << dendl;
              } else if (!used_inos.contains(ino, 1)) {
                derr << "Bad remote link dentry 0x" << std::hex << dir_ino
                     << std::dec << "/" << dname << ", ino " << ino
                     << " not found" << dendl;
                std::string key;
                dentry_key_t dn_key(CEPH_NOSNAP, dname.c_str());
                dn_key.encode(key);
                to_remove[dirfrag_t(dir_ino, frag_id)].insert(key);
              } else if (stale_stray_inodes.count(ino)) {
                derr << "Stale remote dentry 0x" << std::hex << dir_ino
                     << std::dec << "/" << dname << ", ino " << ino
                     << " is in stray dir with nlink 0" << dendl;
                std::string key;
                dentry_key_t dn_key(CEPH_NOSNAP, dname.c_str());
                dn_key.encode(key);
                to_remove[dirfrag_t(dir_ino, frag_id)].insert(key);
              }
            }
          } else {
            derr << "Invalid tag char '" << dentry_type << "' dentry 0x"
                 << dir_ino << std::dec << "/" << dname << dendl;
            return -EINVAL;
          }
        } catch (const buffer::error& err) {
          derr << "Error decoding dentry 0x" << std::hex << dir_ino << std::dec
               << "/" << dname << dendl;
          return -EINVAL;
        }
        progress_tracker->increment();
        progress_tracker->display_progress();
      }
    }
  }

  // The inodes of the dirfrag objects of the root that are not leaves
  // count for the inode tables too
  used_inos.union_of(not_leaf_inos);
  not_leaf_inos.clear();

  map<unsigned, uint64_t> max_ino_map;
  {
    auto prev_max_ino = (uint64_t)1 << 40;
    for (auto p = used_inos.begin(); p != used_inos.end(); ++p) {
      auto cur_max = p.get_start() + p.get_len() - 1;
      if (cur_max < prev_max_ino)
        continue; // system inodes

      if ((prev_max_ino >> 40) != (cur_max >> 40)) {
        unsigned rank = (prev_max_ino >> 40) - 1;
        max_ino_map[rank] = prev_max_ino;
      } else if ((p.get_start() >> 40) != (cur_max >> 40)) {
        unsigned rank = (p.get_start() >> 40) - 1;
        max_ino_map[rank] = ((uint64_t)(rank + 2) << 40) - 1;
      }
      prev_max_ino = cur_max;
    }
    unsigned rank = (prev_max_ino >> 40) - 1;
    max_ino_map[rank] = prev_max_ino;
  }

  used_inos.clear();

  dout(10) << "processing " << dup_primaries.size() << " dup_primaries, "
           << remote_links.size() << " remote_links, "
           << stale_stray_inodes.size() << " stale stray inodes (nlink 0)"
           << dendl;

  for (auto& p : dup_primaries) {

    dout(10) << "handling dup " << p.first << dendl;

    link_info_t newest;
    for (auto& q : p.second) {
      dout(10) << " primary: " << q << dendl;
      if (q.version > newest.version) {
        newest = q;
      } else if (
          q.version == newest.version && !MDS_INO_IS_STRAY(q.dirino) &&
          MDS_INO_IS_STRAY(newest.dirino)) {
        newest = q;
      }
    }
    dout(10) << "newest is: " << newest << dendl;

    for (auto& q : p.second) {
      // in the middle of dir fragmentation?
      if (newest == q) {
        snaps.insert(
            make_move_iterator(begin(q.snaps)),
            make_move_iterator(end(q.snaps)));
        continue;
      }

      std::string key;
      dentry_key_t dn_key(CEPH_NOSNAP, q.name.c_str());
      dn_key.encode(key);
      to_remove[q.dirfrag()].insert(key);
      derr << "Remove duplicated ino 0x" << p.first << " from " << q.dirfrag()
           << "/" << q.name << dendl;
      {
        /* we've removed the injected linkage: don't fix it later */
        auto range = injected_inos.equal_range(p.first);
        for (auto it = range.first; it != range.second;) {
          if (it->second == q) {
            it = injected_inos.erase(it);
          } else {
            ++it;
          }
        }
      }
    }

    int nlink = 0;
    auto q = remote_links.find(p.first);
    if (q != remote_links.end())
      nlink = q->second;
    if (!MDS_INO_IS_STRAY(newest.dirino))
      nlink++;

    nlink = nlink_to_write(p.first, nlink, newest.nlink);
    if (nlink >= 0) {
      derr << "Dup primaries - Bad nlink on " << p.first << " expected "
           << nlink << " has " << newest.nlink << dendl;
      bad_nlink_inos[p.first] = newest;
      bad_nlink_inos[p.first].nlink = nlink;
    } else {
      bad_nlink_inos.erase(p.first);
    }
  }
  dup_primaries.clear();
  remote_links.clear();

  {
    objecter->with_osdmap([&](const OSDMap& o) {
      for (auto p : data_pools) {
        const pg_pool_t* pi = o.get_pg_pool(p);
        if (!pi)
          continue;
        if (pi->snap_seq > last_snap)
          last_snap = pi->snap_seq;
      }
    });

    // The snapshots of the dirfrag objects of the root that are not
    // leaves. For the same snapshot, the dentries of the leaves win.
    snaps.insert(make_move_iterator(begin(not_leaf_snaps)),
                 make_move_iterator(end(not_leaf_snaps)));
    not_leaf_snaps.clear();

    if (!snaps.empty()) {
      if (snaps.rbegin()->first > last_snap)
        last_snap = snaps.rbegin()->first;
    }
  }

  dout(10) << "removing dup dentries from " << to_remove.size() << " objects"
           << dendl;

  for (auto& p : to_remove) {
    object_t frag_oid =
        InodeStore::get_object_name(p.first.ino, p.first.frag, "");

    dout(10) << "removing dup dentries from " << p.first << dendl;

    int r = metadata_io.omap_rm_keys(frag_oid.name, p.second);
    if (r != 0) {
      derr << "Error removing duplicated dentries from " << p.first << dendl;
      return r;
    }
  }
  to_remove.clear();

  dout(10) << "processing " << bad_nlink_inos.size() << " bad_nlink_inos"
           << dendl;

  for (auto& p : bad_nlink_inos) {
    dout(10) << "handling bad_nlink_ino " << p.first << dendl;

    InodeStore inode;
    snapid_t first;
    int r = read_dentry(
        p.second.dirino, p.second.frag, p.second.name, &inode, &first);
    if (r < 0) {
      derr << "Unexpected error reading dentry " << p.second.dirfrag() << "/"
           << p.second.name << ": " << cpp_strerror(r) << dendl;
      continue;
    }

    if (inode.inode->ino != p.first || inode.inode->version != p.second.version)
      continue;

    inode.get_inode()->nlink = p.second.nlink;
    r = metadata_driver->inject_linkage(
        p.second.dirino, p.second.name, p.second.frag, inode, first);
    if (r < 0)
      return r;
  }

  dout(10) << "processing " << injected_inos.size() << " injected_inos"
           << dendl;

  for (auto& p : injected_inos) {
    dout(10) << "handling injected_ino " << p.first << dendl;

    InodeStore inode;
    snapid_t first;
    dout(20) << " fixing linkage (dnfirst) of " << p.second.dirino << ":"
             << p.second.name << dendl;
    int r = read_dentry(
        p.second.dirino, p.second.frag, p.second.name, &inode, &first);
    if (r < 0) {
      derr << "Unexpected error reading dentry " << p.second.dirfrag() << "/"
           << p.second.name << ": " << cpp_strerror(r) << dendl;
      continue;
    }

    if (first != CEPH_NOSNAP) {
      dout(20) << " ????" << dendl;
      continue;
    }

    first = last_snap + 1;
    dout(20) << " first is now " << first << dendl;
    r = metadata_driver->inject_linkage(
        p.second.dirino, p.second.name, p.second.frag, inode, first);
    if (r < 0)
      return r;
  }

  dout(10) << "updating inotable" << dendl;

  for (auto& p : max_ino_map) {
    InoTable inotable(nullptr);
    inotable.set_rank(p.first);
    bool dirty = false;
    int r = metadata_driver->load_table(&inotable);
    if (r < 0) {
      inotable.reset_state();
      dirty = true;
    }
    if (inotable.force_consume_to(p.second))
      dirty = true;
    if (dirty) {
      r = metadata_driver->save_table(&inotable);
      if (r < 0)
        return r;
    }
  }

  dout(10) << "updating snaptable" << dendl;

  {
    ScanLinksSnapServer snaptable;
    snaptable.set_rank(0);
    bool dirty = false;
    int r = metadata_driver->load_table(&snaptable);
    if (r < 0) {
      snaptable.reset_state();
      dirty = true;
    } else if (not_leaf_bad_dentry) {
      // A dentry in a dirfrag object of the root that is not a leaf does
      // not decode. It can be the dentry of a snaprealm: keep each snapshot
      // of the table that no dentry gave. The cost is a snapshot that
      // stays in the table, not a lost snapshot.
      std::ostringstream kept;
      for (const auto &[snapid, info] : snaptable.get_snaps()) {
        if (snaps.emplace(snapid, info).second) {
          kept << " " << snapid.val;
        }
      }
      if (!kept.str().empty()) {
        std::cerr << "scan_links: a dentry in a dirfrag object of the root"
                  << " directory that is not a leaf does not decode. Keeping"
                  << " the snapshots of the snap table that no other dentry"
                  << " refers to:" << kept.str() << "." << std::endl;
      }
    }
    if (snaptable.force_update(last_snap, snaprealm_v2_since, snaps))
      dirty = true;
    if (dirty) {
      r = metadata_driver->save_table(&snaptable);
      if (r < 0)
        return r;
    }
  }
  return 0;
}

int DataScan::scan_frags()
{
  uint64_t total_objects = get_metadata_pool_objects(metadata_io, true);
  auto progress_tracker = std::make_unique<ProgressTracker>(get_progress_operation_name("scan_frags"));
  progress_tracker->set_enable_progress_update(true);
  progress_tracker->start(total_objects);

  bool roots_present;
  int r = driver->check_roots(&roots_present);
  if (r != 0) {
    derr << "Unexpected error checking roots: '"
      << cpp_strerror(r) << "'" << dendl;
    return r;
  }

  if (!roots_present) {
    std::cerr << "Some or all system inodes are absent.  Run 'init' from "
      "one node before running 'scan_inodes'" << std::endl;
    return -EIO;
  }

  // The loop below skips system inodes. The fragtree of the root is only
  // in its inode object: make it agree with the dirfrags of the root
  // first, so that the injections into the root use the right dirfrags.
  // Only worker 0 does this. Two workers that repair at the same time can
  // write different fragtrees: a worker can read the blank leaves that
  // the other worker writes, and build a smaller fragtree from them.
  if (worker_n == 0) {
    r = driver->repair_root_fragtree();
    if (r < 0) {
      return r;
    }
  } else {
    // The injections of this worker into the root need the result of the
    // repair of worker 0. If the inode object of the root is corrupt,
    // worker 0 does not repair, and continues: do the same.
    r = driver->check_root_fragtree();
    if (r == -EUCLEAN) {
      std::cerr << "scan_frags worker " << worker_n << ": the root directory"
                << " is not ready for injections. Worker 0 repairs it first."
                << " Run this worker again when worker 0 has repaired the"
                << " root directory, for example when worker 0 ends."
                << " No entry was injected." << std::endl;
      // -EUCLEAN gives the exit status 139, which a shell also shows for a
      // death by SIGSEGV
      return -EIO;
    } else if (r < 0 && r != -EINVAL) {
      std::cerr << "scan_frags worker " << worker_n << ": cannot examine the"
                << " root directory (" << cpp_strerror(r) << ")."
                << " No entry was injected." << std::endl;
      return r;
    }
  }

  return forall_objects(metadata_io, true, [this, &progress_tracker, &total_objects](
        std::string const &oid,
        uint64_t obj_name_ino,
        uint64_t obj_name_offset) -> int
  {
    int r = 0;
    r = parse_oid(oid, &obj_name_ino, &obj_name_offset);
    if (r != 0) {
      dout(4) << "Bad object name '" << oid << "', skipping" << dendl;
      return r;
    }

    if (obj_name_ino < (1ULL << 40)) {
      // FIXME: we're skipping stray dirs here: if they're
      // orphaned then we should be resetting them some other
      // way
      dout(10) << "Skipping system ino " << obj_name_ino << dendl;
      return 0;
    }

    AccumulateResult accum_res;
    inode_backtrace_t backtrace;

    // Default to inherit layout (i.e. no explicit layout on dir) which is
    // expressed as a zeroed layout struct (see inode_t::has_layout)
    file_layout_t loaded_layout;

    int parent_r = 0;
    bufferlist parent_bl;
    int layout_r = 0;
    bufferlist layout_bl;
    bufferlist op_bl;

    librados::ObjectReadOperation op;
    op.getxattr("parent", &parent_bl, &parent_r);
    op.getxattr("layout", &layout_bl, &layout_r);
    r = metadata_io.operate(oid, &op, &op_bl);
    if (r != 0 && r != -ENODATA) {
      derr << "Unexpected error reading backtrace: " << cpp_strerror(parent_r) << dendl;
      return r;
    }

    if (parent_r != -ENODATA) {
      try {
        auto q = parent_bl.cbegin();
        backtrace.decode(q);
      } catch (buffer::error &e) {
        dout(4) << "Corrupt backtrace on '" << oid << "': " << e.what() << dendl;
        if (!force_corrupt) {
          return -EINVAL;
        } else {
          // Treat backtrace as absent: we'll inject into lost+found
          backtrace = inode_backtrace_t();
        }
      }
    }

    if (layout_r != -ENODATA) {
      try {
        auto q = layout_bl.cbegin();
        decode(loaded_layout, q);
      } catch (buffer::error &e) {
        dout(4) << "Corrupt layout on '" << oid << "': " << e.what() << dendl;
        if (!force_corrupt) {
          return -EINVAL;
        }
      }
    }

    bool have_backtrace = !(backtrace.ancestors.empty());

    // Santity checking backtrace ino against object name
    if (have_backtrace && backtrace.ino != obj_name_ino) {
      dout(4) << "Backtrace ino 0x" << std::hex << backtrace.ino
        << " doesn't match object name ino 0x" << obj_name_ino
        << std::dec << dendl;
      have_backtrace = false;
    }

    uint64_t fnode_version = 0;
    fnode_t fnode;
    r = read_fnode(obj_name_ino, frag_t(), &fnode, &fnode_version);
    if (r == -EINVAL) {
      derr << "Corrupt fnode on " << oid << dendl;
      if (force_corrupt) {
	fnode.fragstat.mtime = 0;
	fnode.fragstat.nfiles = 1;
	fnode.fragstat.nsubdirs = 0;
	fnode.accounted_fragstat = fnode.fragstat;
      } else {
        return r;
      }
    }

    InodeStore dentry;
    build_dir_dentry(obj_name_ino, fnode.accounted_fragstat,
		loaded_layout, &dentry);

    // Inject inode to the metadata pool
    if (have_backtrace) {
      inode_backpointer_t root_bp = *(backtrace.ancestors.rbegin());
      if (MDS_INO_IS_MDSDIR(root_bp.dirino)) {
        /* Special case for strays: even if we have a good backtrace,
         * don't put it in the stray dir, because while that would technically
         * give it linkage it would still be invisible to the user */
        r = driver->inject_lost_and_found(obj_name_ino, dentry);
        if (r < 0) {
          dout(4) << "Error injecting 0x" << std::hex << backtrace.ino
            << std::dec << " into lost+found: " << cpp_strerror(r) << dendl;
          if (r == -EINVAL) {
            dout(4) << "Use --force-corrupt to overwrite structures that "
                       "appear to be corrupt" << dendl;
          }
        }
      } else {
        /* Happy case: we will inject a named dentry for this inode */
        r = driver->inject_with_backtrace(backtrace, dentry);
        if (r < 0) {
          dout(4) << "Error injecting 0x" << std::hex << backtrace.ino
            << std::dec << " with backtrace: " << cpp_strerror(r) << dendl;
          if (r == -EINVAL) {
            dout(4) << "Use --force-corrupt to overwrite structures that "
                       "appear to be corrupt" << dendl;
          }
        }
      }
    } else {
      /* Backtrace-less case: we will inject a lost+found dentry */
      r = driver->inject_lost_and_found(
          obj_name_ino, dentry);
      if (r < 0) {
        dout(4) << "Error injecting 0x" << std::hex << obj_name_ino
          << std::dec << " into lost+found: " << cpp_strerror(r) << dendl;
        if (r == -EINVAL) {
          dout(4) << "Use --force-corrupt to overwrite structures that "
                     "appear to be corrupt" << dendl;
        }
      }
    }

    uint64_t _total_objects = get_pool_objects({&metadata_io});
    if (_total_objects > total_objects) {
      progress_tracker->set_total(_total_objects);
      total_objects = _total_objects;
    }
    progress_tracker->display_progress();

    return r;
  });
}

int MetadataTool::read_fnode(
    inodeno_t ino, frag_t frag, fnode_t *fnode,
    uint64_t *last_version)
{
  ceph_assert(fnode != NULL);

  object_t frag_oid = InodeStore::get_object_name(ino, frag, "");
  bufferlist fnode_bl;
  int r = metadata_io.omap_get_header(frag_oid.name, &fnode_bl);
  *last_version = metadata_io.get_last_version();
  if (r < 0) {
    return r;
  }

  auto old_fnode_iter = fnode_bl.cbegin();
  try {
    (*fnode).decode(old_fnode_iter);
  } catch (const buffer::error &err) {
    return -EINVAL;
  }

  return 0;
}

int MetadataTool::read_dentry(inodeno_t parent_ino, frag_t frag,
                const std::string &dname, InodeStore *inode, snapid_t *dnfirst)
{
  ceph_assert(inode != NULL);

  std::string key;
  dentry_key_t dn_key(CEPH_NOSNAP, dname.c_str());
  dn_key.encode(key);

  std::set<std::string> keys;
  keys.insert(key);
  std::map<std::string, bufferlist> vals;
  object_t frag_oid = InodeStore::get_object_name(parent_ino, frag, "");
  int r = metadata_io.omap_get_vals_by_keys(frag_oid.name, keys, &vals);  
  dout(20) << "oid=" << frag_oid.name
           << " dname=" << dname
           << " frag=" << frag
           << ", r=" << r << dendl;
  if (r < 0) {
    return r;
  }

  if (vals.find(key) == vals.end()) {
    dout(20) << key << " not found in result" << dendl;
    return -ENOENT;
  }

  try {
    auto q = vals[key].cbegin();
    snapid_t first;
    decode(first, q);
    char dentry_type;
    decode(dentry_type, q);
    if (dentry_type == 'I' || dentry_type == 'i') {
      if (dentry_type == 'i') {
        mempool::mds_co::string alternate_name;

        DECODE_START(2, q);
        if (struct_v >= 2)
          decode(alternate_name, q);
        inode->decode(q);
        DECODE_FINISH(q);
      } else {
        inode->decode_bare(q);
      }
    } else {
      dout(20) << "dentry type '" << dentry_type << "': cannot"
                  "read an inode out of that" << dendl;
      return -EINVAL;
    }
    if (dnfirst)
      *dnfirst = first;
  } catch (const buffer::error &err) {
    dout(20) << "encoding error in dentry 0x" << std::hex << parent_ino
             << std::dec << "/" << dname << dendl;
    return -EINVAL;
  }

  return 0;
}

int MetadataTool::read_base_inode(inodeno_t ino, InodeStore *inode)
{
  ceph_assert(inode != NULL);

  const object_t oid = InodeStore::get_object_name(ino, frag_t(), ".inode");
  bufferlist inode_bl;
  int r = metadata_io.read(oid.name, inode_bl, 0, 0);
  if (r < 0) {
    dout(4) << "error reading '" << oid.name << "': " << cpp_strerror(r)
            << dendl;
    return r;
  }

  // The object holds the magic string, then the InodeStore
  try {
    auto q = inode_bl.cbegin();
    std::string magic;
    decode(magic, q);
    if (magic != CEPH_FS_ONDISK_MAGIC) {
      dout(4) << "bad magic '" << magic << "' in '" << oid.name << "'"
              << dendl;
      return -EINVAL;
    }
    inode->decode(q);
  } catch (const buffer::error &err) {
    dout(4) << "corrupt inode object '" << oid.name << "': " << err.what()
            << dendl;
    return -EINVAL;
  }

  return 0;
}

/**
 * Classify the result of a read of the omap header of a dirfrag object.
 * See MetadataTool::probe_fnode().
 */
static int check_fnode_header(int r, const bufferlist &header_bl)
{
  if (r < 0) {
    return r;
  }
  if (header_bl.length() == 0) {
    return -ENODATA;
  }
  try {
    fnode_t fnode;
    auto q = header_bl.cbegin();
    fnode.decode(q);
  } catch (const buffer::error &err) {
    return -EINVAL;
  }
  return 0;
}

int MetadataTool::probe_fnode(inodeno_t ino, frag_t frag,
                              uint64_t *read_version)
{
  ceph_assert(read_version != NULL);

  const object_t frag_oid = InodeStore::get_object_name(ino, frag, "");
  bufferlist header_bl;
  int r = metadata_io.omap_get_header(frag_oid.name, &header_bl);
  *read_version = (r == -ENOENT) ? 0 : metadata_io.get_last_version();
  return check_fnode_header(r, header_bl);
}

/*
 * The maximum number of bits of a dirfrag that
 * build_fragtree_from_dirfrags() examines. The MDS splits a dirfrag with
 * more than mds_bal_split_size (default 10000) entries by
 * mds_bal_split_bits (default 3) bits. 12 bits give 4096 dirfrags, which
 * hold about 40 million entries at the default split size. In the worst
 * case (no dirfrag object exists), the search reads 8191 objects.
 */
static constexpr unsigned FRAGTREE_SEARCH_MAX_BITS = 12;

// The maximum number of reads in flight in build_fragtree_from_dirfrags()
static constexpr size_t FRAGTREE_SEARCH_MAX_AIO = 256;

int MetadataTool::build_fragtree_from_dirfrags(
    inodeno_t ino, fragtree_t *tree, std::set<frag_t> *readable,
    std::set<frag_t> *corrupt)
{
  ceph_assert(tree != NULL);
  ceph_assert(readable != NULL);
  ceph_assert(corrupt != NULL);
  tree->clear();
  readable->clear();
  corrupt->clear();

  // The dirfrags with a corrupt fnode. The search examines their children
  // too, because a dirfrag below can have a readable fnode.
  std::set<frag_t> corrupt_found;

  // Examine the dirfrags one level (number of bits) at a time. Examine
  // the children of a dirfrag only if the dirfrag has no readable fnode.
  std::vector<frag_t> level = {frag_t()};
  while (!level.empty()) {
    std::vector<frag_t> next_level;
    for (size_t start = 0; start < level.size();
         start += FRAGTREE_SEARCH_MAX_AIO) {
      const size_t count =
        std::min(FRAGTREE_SEARCH_MAX_AIO, level.size() - start);
      std::vector<bufferlist> header_bls(count);
      std::vector<int> rvals(count, 0);
      std::vector<librados::AioCompletion*> completions(count, nullptr);

      int r = 0;
      for (size_t i = 0; i < count; ++i) {
        const frag_t fg = level[start + i];
        const object_t oid = InodeStore::get_object_name(ino, fg, "");
        librados::ObjectReadOperation op;
        op.omap_get_header(&header_bls[i], &rvals[i]);
        completions[i] = librados::Rados::aio_create_completion();
        r = metadata_io.aio_operate(oid.name, completions[i], &op, nullptr);
        if (r < 0) {
          derr << "error reading '" << oid.name << "': " << cpp_strerror(r)
               << dendl;
          completions[i]->release();
          completions[i] = nullptr;
          break;
        }
      }

      for (size_t i = 0; i < count; ++i) {
        if (completions[i] == nullptr) {
          continue;
        }
        completions[i]->wait_for_complete();
        int op_r = completions[i]->get_return_value();
        completions[i]->release();
        if (r < 0) {
          continue;
        }

        const frag_t fg = level[start + i];
        if (op_r == 0) {
          op_r = rvals[i];
        }
        op_r = check_fnode_header(op_r, header_bls[i]);
        if (op_r == 0) {
          dout(10) << "dirfrag " << fg << " of " << ino
                   << " has a readable fnode" << dendl;
          readable->insert(fg);
        } else if (op_r == -ENOENT || op_r == -ENODATA || op_r == -EINVAL) {
          dout(20) << "dirfrag " << fg << " of " << ino << ": "
                   << cpp_strerror(op_r) << dendl;
          if (op_r == -EINVAL) {
            corrupt_found.insert(fg);
          }
          if (fg.bits() < FRAGTREE_SEARCH_MAX_BITS) {
            next_level.push_back(fg.make_child(0, 1));
            next_level.push_back(fg.make_child(1, 1));
          }
        } else {
          derr << "error reading dirfrag " << fg << " of " << ino << ": "
               << cpp_strerror(op_r) << dendl;
          r = op_r;
        }
      }
      if (r < 0) {
        return r;
      }
    }
    level.swap(next_level);
  }

  // A dirfrag with a corrupt fnode is a leaf if no other dirfrag with an
  // fnode is below it. Do not drop it: then the tree would have the
  // parent as a leaf, and a new blank dirfrag would hide its dentries.
  for (const auto &fg : corrupt_found) {
    bool below = false;
    for (const auto &other : *readable) {
      if (fg.contains(other)) {
        below = true;
        break;
      }
    }
    for (const auto &other : corrupt_found) {
      if (below) {
        break;
      }
      below = other != fg && fg.contains(other);
    }
    if (!below) {
      dout(4) << "dirfrag " << fg << " of " << ino
              << " has a corrupt fnode: it is a leaf" << dendl;
      corrupt->insert(fg);
    }
  }

  // Split the tree until each of these dirfrags is a leaf. The dirfrags
  // do not overlap: the search does not examine the dirfrags below a
  // readable dirfrag.
  std::set<frag_t> leaves(*readable);
  leaves.insert(corrupt->begin(), corrupt->end());
  for (const auto &fg : leaves) {
    frag_t t;
    while (t != fg) {
      if (tree->is_leaf(t)) {
        tree->split(t, 1);
      }
      t = tree->get_branch_or_leaf(fg);
    }
  }

  dout(4) << "fragtree of " << ino << " from "
          << readable->size() << " readable and " << corrupt->size()
          << " corrupt dirfrag objects: " << std::as_const(*tree) << dendl;
  return 0;
}

int MetadataDriver::load_table(MDSTable *table)
{
  object_t table_oid = table->get_object_name();

  bufferlist table_bl;
  int r = metadata_io.read(table_oid.name, table_bl, 0, 0);
  if (r < 0) {
    derr << "unable to read mds table '" << table_oid.name << "': "
      << cpp_strerror(r) << dendl;
    return r;
  }

  try {
    version_t table_ver;
    auto p = table_bl.cbegin();
    decode(table_ver, p);
    table->decode_state(p);
    table->force_replay_version(table_ver);
  } catch (const buffer::error &err) {
    derr << "unable to decode mds table '" << table_oid.name << "': "
      << err.what() << dendl;
    return -EIO;
  }
  return 0;
}

int MetadataDriver::save_table(MDSTable *table)
{
  object_t table_oid = table->get_object_name();

  bufferlist table_bl;
  encode(table->get_version(), table_bl);
  table->encode_state(table_bl);
  int r = metadata_io.write_full(table_oid.name, table_bl);
  if (r != 0) {
    derr << "error updating mds table " << table_oid.name
      << ": " << cpp_strerror(r) << dendl;
    return r;
  }
  return 0;
}

int MetadataDriver::inject_lost_and_found(
    inodeno_t ino, const InodeStore &dentry)
{
  // The root directory can be fragmented: put the dentry of lost+found
  // into the dirfrag of the root that its name belongs to.
  frag_t root_frag;
  int r = get_frag_of(CEPH_INO_ROOT, "lost+found", &root_frag);
  if (r < 0 && r != -ENOENT) {
    return r;
  }

  // Create lost+found if doesn't exist
  bool created = false;
  r = find_or_create_dirfrag(CEPH_INO_ROOT, root_frag, &created);
  if (r < 0) {
    return r;
  }
  InodeStore lf_ino;
  r = read_dentry(CEPH_INO_ROOT, root_frag, "lost+found", &lf_ino);
  if (r == -ENOENT || r == -EINVAL) {
    if (r == -EINVAL && !force_corrupt) {
      return r;
    }

    // To have a directory not specify a layout, give it zeros (see
    // inode_t::has_layout)
    file_layout_t inherit_layout;

    // Construct LF inode
    frag_info_t fragstat;
    fragstat.nfiles = 1,
    build_dir_dentry(CEPH_INO_LOST_AND_FOUND, fragstat, inherit_layout, &lf_ino);

    // Inject link to LF inode in the root dir
    r = inject_linkage(CEPH_INO_ROOT, "lost+found", root_frag, lf_ino);
    if (r < 0) {
      return r;
    }
  } else {
    if (!(lf_ino.inode->mode & S_IFDIR)) {
      derr << "lost+found exists but is not a directory!" << dendl;
      // In this case we error out, and the user should do something about
      // this problem.
      return -EINVAL;
    }
  }

  r = find_or_create_dirfrag(CEPH_INO_LOST_AND_FOUND, frag_t(), &created);
  if (r < 0) {
    return r;
  }

  const std::string dname = lost_found_dname(ino);

  // Write dentry into lost+found dirfrag
  return inject_linkage(lf_ino.inode->ino, dname, frag_t(), dentry);
}


// The maximum number of ancestors that get_frag_of() examines to find the
// fragtree of a directory. Each ancestor adds a stack frame.
static constexpr unsigned GET_FRAG_OF_MAX_DEPTH = 1024;

int MetadataDriver::get_frag_of(
    inodeno_t dirino,
    const std::string &target_dname,
    frag_t *result_ft,
    unsigned depth)
{
  object_t root_frag_oid = InodeStore::get_object_name(dirino, frag_t(), "");

  dout(20) << "dirino=" << dirino << " target_dname=" << target_dname
           << " depth=" << depth << dendl;

  // A base inode (the root directory or an MDS directory) has no parent
  // dentry. Read its fragtree from its inode object.
  if (MDS_INO_IS_BASE(dirino)) {
    InodeStore base_inode;
    InodeStore *inode = &base_inode;
    if (dirino == CEPH_INO_ROOT && root_inode) {
      // The check or the repair of the root read the inode object already
      inode = root_inode.get();
    } else {
      int r = read_base_inode(dirino, &base_inode);
      if (r == -ENOENT || r == -EINVAL) {
        dout(4) << "No readable inode object for base inode " << dirino
                << ": cannot determine fragtree" << dendl;
        return -ENOENT;
      } else if (r < 0) {
        return r;
      }
    }
    *result_ft = inode->pick_dirfrag(target_dname);
    dout(20) << "base inode fragtree is " << std::as_const(inode->dirfragtree)
             << ", frag is " << *result_ft << dendl;
    return 0;
  }

  // Find and load fragtree if existing dirfrag
  // ==========================================
  bool have_backtrace = false; 
  bufferlist parent_bl;
  int r = metadata_io.getxattr(root_frag_oid.name, "parent", parent_bl);
  if (r == -ENODATA) {
    dout(10) << "No backtrace on '" << root_frag_oid << "'" << dendl;
  } else if (r < 0) {
    dout(4) << "Unexpected error on '" << root_frag_oid << "': "
      << cpp_strerror(r) << dendl;
    return r;
  }

  // Deserialize backtrace
  inode_backtrace_t backtrace;
  if (parent_bl.length()) {
    try {
      auto q = parent_bl.cbegin();
      backtrace.decode(q);
      have_backtrace = true;
    } catch (buffer::error &e) {
      dout(4) << "Corrupt backtrace on '" << root_frag_oid << "': "
	      << e.what() << dendl;
    }
  }

  if (!(have_backtrace && backtrace.ancestors.size())) {
    // Can't work out fragtree without a backtrace
    dout(4) << "No backtrace on '" << root_frag_oid
            << "': cannot determine fragtree" << dendl;
    return -ENOENT;
  }

  // The parentage of dirino
  const inode_backpointer_t &bp = *(backtrace.ancestors.begin());

  // The inode of dirino's parent
  const inodeno_t parent_ino = bp.dirino;

  // The dname of dirino in its parent.
  const std::string &parent_dname = bp.dname;

  dout(20) << "got backtrace parent " << parent_ino << "/"
           << parent_dname << dendl;

  // The primary dentry for dirino
  InodeStore existing_dentry;

  // A base parent (the root directory) has its fragment tree in its inode
  // object: read the dentry from the dirfrag that this fragment tree
  // gives. Do not read the dirfrag 0/0 first: after a split of the root,
  // the object 1.00000000 is not a leaf, and it can hold old dentries
  // (from "cephfs-journal-tool event recover_dentries"). If the inode
  // object is not readable, try the dirfrag 0/0, as for other parents.
  frag_t first_frag;
  bool first_frag_known = false;
  if (MDS_INO_IS_BASE(parent_ino)) {
    r = get_frag_of(parent_ino, parent_dname, &first_frag, depth + 1);
    if (r == 0) {
      first_frag_known = true;
    } else if (r != -ENOENT) {
      return r;
    }
  }

  // See if we can find ourselves in dirfrag zero of the parent: this
  // is a fast path that avoids needing to go further up the tree
  // if the parent isn't fragmented (worst case we would have to
  // go all the way to the root)
  r = read_dentry(parent_ino, first_frag, parent_dname, &existing_dentry);
  if (r >= 0) {
    // Great, fast path: return the fragtree from here
    if (existing_dentry.inode->ino != dirino) {
      dout(4) << "Unexpected inode in dentry! " << existing_dentry.inode->ino
              << " vs expected " << dirino << dendl;
      return -ENOENT;
    }
    dout(20) << "fast path, fragtree is "
             << std::as_const(existing_dentry.dirfragtree) << dendl;
    *result_ft = existing_dentry.pick_dirfrag(target_dname);
    dout(20) << "frag is " << *result_ft << dendl;
    return 0;
  } else if (r == -ENOENT && first_frag_known) {
    // The dentry is not in the dirfrag that the fragtree of the base
    // parent gives
    return -ENOENT;
  } else if (r == -ENOENT) {
    // Dentry not present in 0th frag, must read parent's fragtree
    if (depth >= GET_FRAG_OF_MAX_DEPTH) {
      dout(4) << "Too many ancestors of " << dirino
              << ": cannot determine fragtree" << dendl;
      return -ENOENT;
    }
    frag_t parent_frag;
    r = get_frag_of(parent_ino, parent_dname, &parent_frag, depth + 1);
    if (r == 0) {
      // We have the parent fragtree, so try again to load our dentry
      r = read_dentry(parent_ino, parent_frag, parent_dname, &existing_dentry);
      if (r >= 0) {
        // Got it! As in the fast path, the dentry can be of a different
        // directory, for example after a rename with an old backtrace.
        if (existing_dentry.inode->ino != dirino) {
          dout(4) << "Unexpected inode in dentry! "
                  << existing_dentry.inode->ino << " vs expected " << dirino
                  << dendl;
          return -ENOENT;
        }
        *result_ft = existing_dentry.pick_dirfrag(target_dname);
        dout(20) << "resolved via parent, frag is " << *result_ft << dendl;
        return 0;
      } else {
        if (r == -EINVAL || r == -ENOENT) {
          return -ENOENT;  // dentry missing or corrupt, so frag is missing
        } else {
          return r;
        }
      }
    } else {
      // Couldn't resolve parent fragtree, so can't find ours.
      return r;
    }
  } else if (r == -EINVAL) {
    // Unreadable dentry, can't know the fragtree.
    return -ENOENT;
  } else {
    // Unexpected error, raise it
    return r;
  }
}


int MetadataDriver::inject_with_backtrace(
    const inode_backtrace_t &backtrace, const InodeStore &dentry)
    
{

  // On dirfrags
  // ===========
  // In order to insert something into a directory, we first (ideally)
  // need to know the fragtree for the directory.  Sometimes we can't
  // get that, in which case we just go ahead and insert it into
  // fragment zero for a good chance of that being the right thing
  // anyway (most moderate-sized dirs aren't fragmented!)

  // On ancestry
  // ===========
  // My immediate ancestry should be correct, so if we can find that
  // directory's dirfrag then go inject it there.  This works well
  // in the case that this inode's dentry was somehow lost and we
  // are recreating it, because the rest of the hierarchy
  // will probably still exist.
  //
  // It's more of a "better than nothing" approach when rebuilding
  // a whole tree, as backtraces will in general not be up to date
  // beyond the first parent, if anything in the trace was ever
  // moved after the file was created.

  // On inode numbers
  // ================
  // The backtrace tells us inodes for each of the parents.  If we are
  // creating those parent dirfrags, then there is a risk that somehow
  // the inode indicated here was also used for data (not a dirfrag) at
  // some stage.  That would be a zany situation, and we don't check
  // for it here, because to do so would require extra IOs for everything
  // we inject, and anyway wouldn't guarantee that the inode number
  // wasn't in use in some dentry elsewhere in the metadata tree that
  // just happened not to have any data objects.

  // On multiple workers touching the same traces
  // ============================================
  // When creating linkage for a directory, *only* create it if we are
  // also creating the object.  That way, we might not manage to get the
  // *right* linkage for a directory, but at least we won't multiply link
  // it.  We assume that if a root dirfrag exists for a directory, then
  // it is linked somewhere (i.e. that the metadata pool is not already
  // inconsistent).
  //
  // Making sure *that* is true is someone else's job!  Probably someone
  // who is not going to run in parallel, so that they can self-consistently
  // look at versions and move things around as they go.
  // Note this isn't 100% safe: if we die immediately after creating dirfrag
  // object, next run will fail to create linkage for the dirfrag object
  // and leave it orphaned.

  inodeno_t ino = backtrace.ino;
  dout(10) << "  inode: 0x" << std::hex << ino << std::dec << dendl;
  for (std::vector<inode_backpointer_t>::const_iterator i = backtrace.ancestors.begin();
      i != backtrace.ancestors.end(); ++i) {
    const inode_backpointer_t &backptr = *i;
    dout(10) << "  backptr: 0x" << std::hex << backptr.dirino << std::dec
      << "/" << backptr.dname << dendl;

    // Examine root dirfrag for parent
    const inodeno_t parent_ino = backptr.dirino;
    const std::string dname = backptr.dname;

    frag_t fragment;
    int r = get_frag_of(parent_ino, dname, &fragment);
    if (r == -ENOENT) {
      // Don't know fragment, fall back to assuming root
      dout(20) << "don't know fragment for 0x" << std::hex <<
        parent_ino << std::dec << "/" << dname << ", will insert to root"
        << dendl;
    }

    // Find or create dirfrag
    // ======================
    bool created_dirfrag;
    r = find_or_create_dirfrag(parent_ino, fragment, &created_dirfrag);
    if (r < 0) {
      return r;
    }

    // Check if dentry already exists
    // ==============================
    InodeStore existing_dentry;
    r = read_dentry(parent_ino, fragment, dname, &existing_dentry);
    bool write_dentry = false;
    if (r == -ENOENT || r == -EINVAL) {
      if (r == -EINVAL && !force_corrupt) {
        return r;
      }
      // Missing or corrupt dentry
      write_dentry = true;
    } else if (r < 0) {
      derr << "Unexpected error reading dentry 0x" << std::hex
        << parent_ino << std::dec << "/"
        << dname << ": " << cpp_strerror(r) << dendl;
      break;
    } else {
      // Dentry already present, does it link to me?
      if (existing_dentry.inode->ino == ino) {
        dout(20) << "Dentry 0x" << std::hex
          << parent_ino << std::dec << "/"
          << dname << " already exists and points to me" << dendl;
      } else {
        derr << "Dentry 0x" << std::hex
          << parent_ino << std::dec << "/"
          << dname << " already exists but points to 0x"
          << std::hex << existing_dentry.inode->ino << std::dec << dendl;
        // Fall back to lost+found!
        return inject_lost_and_found(backtrace.ino, dentry);
      }
    }

    // Inject linkage
    // ==============

    if (write_dentry) {
      if (i == backtrace.ancestors.begin()) {
        // This is the linkage for the file of interest
        dout(10) << "Linking inode 0x" << std::hex << ino
          << " at 0x" << parent_ino << "/" << dname << std::dec
          << " with size=" << dentry.inode->size << " bytes" << dendl;

        /* NOTE: dnfirst fixed in scan_links */
        r = inject_linkage(parent_ino, dname, fragment, dentry);
      } else {
        // This is the linkage for an ancestor directory
        dout(10) << "Linking ancestor directory of inode 0x" << std::hex << ino
                 << " at 0x" << std::hex << parent_ino
                 << ":" << dname << dendl;

        InodeStore ancestor_dentry;
        auto inode = ancestor_dentry.get_inode();
        inode->mode = 0755 | S_IFDIR;

        // Set nfiles to something non-zero, to fool any other code
        // that tries to ignore 'empty' directories.  This won't be
        // accurate, but it should avoid functional issues.

        inode->dirstat.nfiles = 1;
        inode->dir_layout.dl_dir_hash =
                               g_conf()->mds_default_dir_hash;

        inode->nlink = 1;
        inode->ino = ino;
        inode->uid = g_conf()->mds_root_ino_uid;
        inode->gid = g_conf()->mds_root_ino_gid;
        inode->version = 1;
        inode->backtrace_version = 1;
        /* NOTE: dnfirst fixed in scan_links */
        r = inject_linkage(parent_ino, dname, fragment, ancestor_dentry);
      }

      if (r < 0) {
        return r;
      }
    }

    // N.B.: when the metadata pool has suffered a partial loss (like one PG), then
    // an arbitrary ancestor dirfrag may be missing. We need to traverse up the
    // backtrace ancestry to create those missing dirfrags/links. There is a risk
    // that we create duplicate primary links to a directory this way. scan_links
    // will catch this and pick either a legitimate link (with a version >1) or
    // an arbitrary injected link, removing the others.
    ino = parent_ino;
  }

  return 0;
}

int MetadataDriver::find_or_create_dirfrag(
    inodeno_t ino,
    frag_t fragment,
    bool *created)
{
  ceph_assert(created != NULL);

  fnode_t existing_fnode;
  *created = false;

  uint64_t read_version = 0;
  int r = read_fnode(ino, fragment, &existing_fnode, &read_version);
  dout(10) << "read_version = " << read_version << dendl;

  if (ino == CEPH_INO_ROOT && (r == -ENOENT || r == -EINVAL)) {
    // The fragment tree of the root in its inode object can be older than
    // the dirfrag objects. A blank dirfrag here would hide the entries of
    // the root, so do not write one, also not with --force-corrupt.
    if (unusable_root_frags.insert(fragment).second) {
      uint64_t unused = 0;
      const int probe_r = probe_fnode(ino, fragment, &unused);
      const object_t oid = InodeStore::get_object_name(ino, fragment, "");
      // If the inode object of the root is not readable, the injection
      // uses the dirfrag 0/0, and "scan_frags" does not repair the tree
      InodeStore root;
      const int root_r = read_base_inode(ino, &root);
      const object_t inode_oid =
        InodeStore::get_object_name(ino, frag_t(), ".inode");
      std::ostringstream msg;
      msg << "Root directory: cannot inject into dirfrag " << fragment
          << ": the object " << oid.name
          << (probe_r == -ENOENT ? " does not exist" :
              probe_r == -ENODATA ? " has no fnode" :
              " has a corrupt fnode")
          << ".";
      if (root_r == -ENOENT || root_r == -EINVAL) {
        msg << " The inode object " << inode_oid.name << " is missing or"
            << " corrupt (" << cpp_strerror(root_r) << "), so the fragment"
            << " tree of the root directory is not known. Run"
            << " 'cephfs-data-scan init --force-init' to write a new root"
            << " inode with the fragment tree of the dirfrag objects, then"
            << " run this command again.";
      } else {
        msg << " Run 'cephfs-data-scan scan_frags' to repair the dirfrags"
            << " of the root directory, then run this command again.";
      }
      std::cerr << msg.str() << std::endl;
    }
    return -ENOENT;
  } else if (r == -ENOENT || r == -EINVAL) {
    if (r == -EINVAL && !force_corrupt) {
      return r;
    }

    if (read_version) {
      ceph_assert(r == -EINVAL);
    } else {
      ceph_assert(r == -ENOENT);
    }

    // Missing or corrupt fnode, create afresh
    return write_blank_fnode(ino, fragment, read_version, created);
  } else if (r < 0) {
    derr << "Unexpected error reading dirfrag " << ino << " : " << cpp_strerror(r) << dendl;
    return r;
  } else {
    dout(20) << "Dirfrag already exists: " << ino << "." << fragment << dendl;
  }

  return 0;
}

int MetadataDriver::write_blank_fnode(
    inodeno_t ino,
    frag_t fragment,
    uint64_t read_version,
    bool *created)
{
  ceph_assert(created != NULL);
  *created = false;

  bufferlist fnode_bl;
  fnode_t blank_fnode;
  blank_fnode.version = 1;
  // mark it as non-empty
  blank_fnode.fragstat.nfiles = 1;
  blank_fnode.accounted_fragstat = blank_fnode.fragstat;
  blank_fnode.damage_flags |= (DAMAGE_STATS | DAMAGE_RSTATS);
  blank_fnode.encode(fnode_bl);


  librados::ObjectWriteOperation op;

  if (read_version) {
    // Case A: We must assert that the version isn't changed since we saw the object
    // was unreadable, to avoid the possibility of two data-scan processes
    // both creating the frag.
    op.assert_version(read_version);
  } else {
    // Case B: The object didn't exist in read_fnode, so while creating it we must
    // use an exclusive create to correctly populate *creating with
    // whether we created it ourselves or someone beat us to it.
    op.create(true);
  }

  object_t frag_oid = InodeStore::get_object_name(ino, fragment, "");
  op.omap_set_header(fnode_bl);
  int r = metadata_io.operate(frag_oid.name, &op);
  if (r == -ERANGE || r == -EOVERFLOW || r == -EEXIST) {
    // Someone else wrote it (see cases A and B above). The OSD returns
    // ERANGE when the object version is higher than read_version.
    dout(10) << "Dirfrag creation race: " << ino << "." << fragment << dendl;
    *created = false;
    return 0;
  } else if (r < 0) {
    // We were unable to create or write it, error out
    derr << "Failed to create dirfrag " << ino << ": " << cpp_strerror(r) << dendl;
    return r;
  } else {
    // Success: the dirfrag object now exists with a value header
    dout(10) << "Created dirfrag: " << ino << dendl;
    *created = true;
  }

  return 0;
}

int MetadataDriver::inject_linkage(
    inodeno_t dir_ino, const std::string &dname,
    const frag_t fragment, const InodeStore &inode, const snapid_t dnfirst)
{
  object_t frag_oid = InodeStore::get_object_name(dir_ino, fragment, "");

  std::string key;
  dentry_key_t dn_key(CEPH_NOSNAP, dname.c_str());
  dn_key.encode(key);

  bufferlist dentry_bl;
  encode(dnfirst, dentry_bl);
  encode('I', dentry_bl);
  inode.encode_bare(dentry_bl, CEPH_FEATURES_SUPPORTED_DEFAULT);

  // Write out
  std::map<std::string, bufferlist> vals;
  vals[key] = dentry_bl;
  int r = metadata_io.omap_set(frag_oid.name, vals);
  if (r != 0) {
    derr << "Error writing dentry " << dir_ino << "/" << dname << ": " << cpp_strerror(r) << dendl;
    return r;
  } else {
    dout(20) << "Injected dentry " << dir_ino << "/" << dname << " pointing to " << inode.inode->ino << dendl;
    return 0;
  }
}


int MetadataDriver::init(
  librados::Rados &rados, std::string &metadata_pool_name, const FSMap *fsmap,
  fs_cluster_id_t fscid)
{
  if (metadata_pool_name.empty()) {
    auto& fs =  fsmap->get_filesystem(fscid);
    int64_t const metadata_pool_id = fs.get_mds_map().get_metadata_pool();

    dout(4) << "resolving metadata pool " << metadata_pool_id << dendl;
    int r = rados.pool_reverse_lookup(metadata_pool_id, &metadata_pool_name);
    if (r < 0) {
      derr << "Pool " << metadata_pool_id
	   << " identified in MDS map not found in RADOS!" << dendl;
      return r;
    }
    dout(4) << "found metadata pool '" << metadata_pool_name << "'" << dendl;
  } else {
    dout(4) << "forcing metadata pool '" << metadata_pool_name << "'" << dendl;
  }
  return rados.ioctx_create(metadata_pool_name.c_str(), metadata_io);
}

int LocalFileDriver::init(
  librados::Rados &rados, std::string &metadata_pool_name, const FSMap *fsmap,
  fs_cluster_id_t fscid)
{
  return 0;
}

int LocalFileDriver::inject_data(
    const std::string &file_path,
    uint64_t size,
    uint32_t chunk_size,
    inodeno_t ino)
{
  // Scrape the file contents out of the data pool and into the
  // local filesystem
  std::fstream f;
  f.open(file_path.c_str(), std::fstream::out | std::fstream::binary);

  for (uint64_t offset = 0; offset < size; offset += chunk_size) {
    bufferlist bl;

    char buf[32];
    snprintf(buf, sizeof(buf),
        "%llx.%08llx",
        (unsigned long long)ino,
        (unsigned long long)(offset / chunk_size));
    std::string oid(buf);

    int r = data_io.read(oid, bl, chunk_size, 0);

    if (r <= 0 && r != -ENOENT) {
      derr << "error reading data object '" << oid << "': "
        << cpp_strerror(r) << dendl;
      f.close();
      return r;
    } else if (r >=0) {
      
      f.seekp(offset);
      bl.write_stream(f);
    }
  }
  f.close();

  return 0;
}


int LocalFileDriver::inject_with_backtrace(
    const inode_backtrace_t &bt,
    const InodeStore &dentry)
{
  std::string path_builder = path;

  // Iterate through backtrace creating directory parents
  std::vector<inode_backpointer_t>::const_reverse_iterator i;
  for (i = bt.ancestors.rbegin();
      i != bt.ancestors.rend(); ++i) {

    const inode_backpointer_t &backptr = *i;
    path_builder += "/";
    path_builder += backptr.dname;

    // Last entry is the filename itself
    bool is_file = (i + 1 == bt.ancestors.rend());
    if (is_file) {
      // FIXME: inject_data won't cope with interesting (i.e. striped)
      // layouts (need a librados-compatible Filer to read these)
      inject_data(path_builder, dentry.inode->size,
		  dentry.inode->layout.object_size, bt.ino);
    } else {
      int r = mkdir(path_builder.c_str(), 0755);
      if (r != 0 && r != -EPERM) {
        derr << "error creating directory: '" << path_builder << "': "
          << cpp_strerror(r) << dendl;
        return r;
      }
    }
  }

  return 0;
}

int LocalFileDriver::inject_lost_and_found(
    inodeno_t ino,
    const InodeStore &dentry)
{
  std::string lf_path = path + "/lost+found";
  int r = mkdir(lf_path.c_str(), 0755);
  if (r != 0 && r != -EPERM) {
    derr << "error creating directory: '" << lf_path << "': "
      << cpp_strerror(r) << dendl;
    return r;
  }
  
  std::string file_path = lf_path + "/" + lost_found_dname(ino);
  return inject_data(file_path, dentry.inode->size,
		     dentry.inode->layout.object_size, ino);
}

int LocalFileDriver::init_roots(int64_t data_pool_id)
{
  // Ensure that the path exists and is a directory
  bool exists;
  int r = check_roots(&exists);
  if (r != 0) {
    return r;
  }

  if (exists) {
    return 0;
  } else {
    return ::mkdir(path.c_str(), 0755);
  }
}

int LocalFileDriver::repair_root_fragtree()
{
  // Files in a local directory have no fragment tree
  return 0;
}

int LocalFileDriver::check_root_fragtree()
{
  // Files in a local directory have no fragment tree
  return 0;
}

int LocalFileDriver::check_roots(bool *result)
{
  // Check if the path exists and is a directory
  DIR *d = ::opendir(path.c_str());
  if (d == NULL) {
    *result = false;
  } else {
    int r = closedir(d);
    if (r != 0) {
      // Weird, but maybe possible with e.g. stale FD on NFS mount?
      *result = false;
    } else {
      *result = true;
    }
  }

  return 0;
}

void MetadataTool::build_file_dentry(
    inodeno_t ino, uint64_t file_size, time_t file_mtime,
    const file_layout_t &layout, InodeStore *out, std::string symlink)
{
  ceph_assert(out != NULL);

  auto inode = out->get_inode();
  if(!symlink.empty()) {
    inode->mode = 0777 | S_IFLNK;
    out->symlink = symlink;
  }
  else {
    inode->mode = 0500 | S_IFREG;
  }

  inode->size = file_size;
  inode->max_size_ever = file_size;
  inode->mtime.tv.tv_sec = file_mtime;
  inode->atime.tv.tv_sec = file_mtime;
  inode->ctime.tv.tv_sec = file_mtime;

  inode->layout = layout;

  inode->truncate_seq = 1;
  inode->truncate_size = -1ull;

  inode->inline_data.version = CEPH_INLINE_NONE;

  inode->nlink = 1;
  inode->ino = ino;
  inode->version = 1;
  inode->backtrace_version = 1;
  inode->uid = g_conf()->mds_root_ino_uid;
  inode->gid = g_conf()->mds_root_ino_gid;
}

void MetadataTool::build_dir_dentry(
    inodeno_t ino, const frag_info_t &fragstat,
    const file_layout_t &layout, InodeStore *out)
{
  ceph_assert(out != NULL);

  auto inode = out->get_inode();
  inode->mode = 0755 | S_IFDIR;
  inode->dirstat = fragstat;
  inode->mtime.tv.tv_sec = fragstat.mtime;
  inode->atime.tv.tv_sec = fragstat.mtime;
  inode->ctime.tv.tv_sec = fragstat.mtime;

  inode->layout = layout;
  inode->dir_layout.dl_dir_hash = g_conf()->mds_default_dir_hash;

  inode->truncate_seq = 1;
  inode->truncate_size = -1ull;

  inode->inline_data.version = CEPH_INLINE_NONE;

  inode->nlink = 1;
  inode->ino = ino;
  inode->version = 1;
  inode->backtrace_version = 1;
  inode->uid = g_conf()->mds_root_ino_uid;
  inode->gid = g_conf()->mds_root_ino_gid;
}
