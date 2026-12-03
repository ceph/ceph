// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "Model.h"

using Model = ceph::io_exerciser::Model;

Model::Model(const std::string& primary_oid, const std::string& secondary_oid,
             uint64_t block_size, bool delete_objects)
    : num_io(0), primary_oid_base(primary_oid), primary_oid(primary_oid), secondary_oid(secondary_oid),
      block_size(block_size), delete_objects(delete_objects)
{}

const std::string Model::get_primary_oid() const { return primary_oid; }

const std::string Model::get_secondary_oid() const { return secondary_oid; }

void Model::set_primary_oid(const std::string& new_oid) {
    primary_oid = new_oid;
}

void Model::set_secondary_oid(const std::string& new_oid) {
    secondary_oid = new_oid;
}

void Model::swap_primary_secondary_oid() {
    std::string old_primary;
    old_primary = get_primary_oid();
    set_primary_oid(get_secondary_oid());
    set_secondary_oid(old_primary);
}

const uint64_t Model::get_block_size() const { return block_size; }

int Model::get_num_io() const { return num_io; }

void Model::configure_error_handling(bool continue_on_error, size_t max_errors,
                                     bool log_errors) {
    std::lock_guard l(error_lock);
    this->continue_on_error = continue_on_error;
    this->max_errors = max_errors;
    this->log_errors = log_errors;
}

bool Model::record_error(IoError err) {
    std::lock_guard l(error_lock);
    err.primary = errors.empty();
    errors.push_back(std::move(err));
    const bool over_limit = (max_errors != 0 && errors.size() >= max_errors);
    if (!continue_on_error || over_limit) {
        stop_requested = true;
    }
    return !stop_requested;
}

bool Model::should_stop() const {
    std::lock_guard l(error_lock);
    return stop_requested;
}

bool Model::has_errors() const {
    std::lock_guard l(error_lock);
    return !errors.empty();
}

size_t Model::error_count() const {
    std::lock_guard l(error_lock);
    return errors.size();
}

std::vector<ceph::io_exerciser::IoError> Model::get_errors() const {
    std::lock_guard l(error_lock);
    return errors;
}
