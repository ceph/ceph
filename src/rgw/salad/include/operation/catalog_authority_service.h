// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "operation/catalog_authority_io.h"

#include <concepts>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <system_error>
#include <type_traits>
#include <utility>

namespace rgw::salad::operation {

// Writable storage reports an optimistic version conflict with an empty
// result; indeterminate or storage failures throw:
template <typename StorageT>
concept writable_catalog_authority_storage =
  catalog_authority_storage<StorageT> && requires(
  StorageT& storage,
  const std::optional<std::uint64_t> expected_version,
  const validated::catalog_authority& authority)
{
  { storage.execution_epoch() } -> std::same_as<catalog_execution_epoch>;
  { storage.commit_catalog_authority(expected_version, authority) } ->
    std::same_as<std::optional<std::uint64_t>>;
};

// Migration operations must be idempotent for one transition identity. The
// caller holds external mutation and topology quiescence throughout the
// operation. drain_quiesced_source() returns the exact durable source revision
// after admitted work has drained. A void operation either completes or throws:
template <typename MigrationT>
concept catalog_authority_migration =
  requires {
    typename MigrationT::source_type;
    typename MigrationT::target_type;
  } && catalog_store<typename MigrationT::source_type> &&
       catalog_store<typename MigrationT::target_type> &&
       (!std::same_as<typename MigrationT::source_type,
                      typename MigrationT::target_type>) &&
       (catalog_store_name<typename MigrationT::source_type>() !=
        catalog_store_name<typename MigrationT::target_type>()) && requires(
  MigrationT& migration,
  const catalog_authority_transition& transition,
  const catalog_revision& revision,
  const catalog_execution_epoch execution,
  std::stop_token cancellation)
{
  { migration.copy_target(transition, execution, cancellation) } ->
    std::same_as<std::optional<catalog_revision>>;
  { migration.drain_quiesced_source(transition, execution, cancellation) } ->
    std::same_as<std::optional<catalog_revision>>;
  { migration.prepare_target(transition, revision, execution, cancellation) } ->
    std::same_as<prepared_catalog_generation>;
  { migration.disable_source(transition, execution, cancellation) } ->
    std::same_as<void>;
  { migration.disable_sinks(execution, cancellation) } ->
    std::same_as<void>;
  { migration.restore_source(transition, execution, cancellation) } ->
    std::same_as<void>;
  { migration.activate_target(
      transition, prepared_catalog_generation {}, execution, cancellation) } ->
    std::same_as<void>;
  { migration.resume(
      catalog_authority_binding<typename MigrationT::target_type> {},
      transition.identity, execution, cancellation) } ->
    std::same_as<void>;
  { migration.resume(
      catalog_authority_binding<typename MigrationT::source_type> {},
      transition.identity, execution, cancellation) } ->
    std::same_as<void>;
};

// Advances one bucket's durable authority protocol by at most one control
// state. Backend work may itself be bounded and report that it remains busy.
// The writable storage represents one distributed execution claim. Its epoch
// fences every backend operation, and its commits must fail after that claim
// expires:
template <writable_catalog_authority_storage StorageT>
class basic_catalog_authority_service final {
  StorageT& storage;
  std::size_t maximum_commit_attempts;

 public:
  explicit basic_catalog_authority_service(
    StorageT& storage,
    const std::size_t maximum_attempts = 16)
    : storage(storage), maximum_commit_attempts(maximum_attempts)
  {
    if (0 == maximum_attempts) {
      throw std::invalid_argument {
        "SALad catalog authority requires at least one commit attempt"
      };
    }

    validate_catalog_execution_epoch(storage.execution_epoch());
  }

  [[nodiscard]] catalog_authority_status inspect() const
  {
    return status_for(observe_catalog_authority(storage));
  }

  template <catalog_authority_migration MigrationT>
  [[nodiscard]] catalog_authority_status advance(
    MigrationT& migration,
    const catalog_transition_identity identity,
    const std::stop_token cancellation = {})
  try
  {
    using source_type = typename MigrationT::source_type;
    using target_type = typename MigrationT::target_type;
    const auto execution = storage.execution_epoch();

    require_identity(identity);
    require_not_cancelled(cancellation);

    const auto observed = observe_catalog_authority(storage);
    const auto& state = observed.authority.get().state;

    if (std::holds_alternative<quarantined_catalog_authority>(state)) {
      return status_for(observed);
    }

    if (const auto *stable = std::get_if<stable_catalog_authority>(&state)) {
      if (names_catalog_store<target_type>(stable->store)) {
        if (identity != stable->last_transition) {
          throw std::logic_error {
            "SALad catalog authority already names the requested store"
          };
        }

        return resume_stable<target_type>(
          migration, observed, identity, execution, cancellation);
      }

      if (!names_catalog_store<source_type>(stable->store)) {
        throw std::logic_error {
          "SALad catalog authority names another source store"
        };
      }

      const auto expected = transition_to<source_type, target_type>(
        *stable, identity);
      auto advanced = update(observed, [&](auto& record) {
        if (transition_belongs_to(record.state, expected)) {
          return;
        }

        const auto& current = require_stable<source_type>(record, identity);
        record.state = copying_catalog_authority {
          .transition = transition_to<source_type, target_type>(
            current, identity)
        };
      }, cancellation);

      return resume_stable<target_type>(
        migration, advanced, identity, execution, cancellation);
    }

    if (const auto *copying =
          std::get_if<copying_catalog_authority>(&state)) {
      require_transition<source_type, target_type>(
        copying->transition, identity);

      if (!copying->copied_revision) {
        auto revision = migration.copy_target(
          copying->transition, execution, cancellation);

        if (!revision) {
          return resume_stable<target_type>(
            migration, observed, identity, execution, cancellation);
        }

        validate_catalog_revision(*revision);

        auto advanced = update(observed, [&](auto& record) {
          if (transition_completed_by<target_type>(
                record.state, copying->transition)) {
            return;
          }

          if (const auto *fenced =
                std::get_if<fenced_catalog_authority>(&record.state)) {
            require_transition(fenced->transition, copying->transition);

            if (fenced->prepared.source_revision != *revision) {
              throw catalog_authority_contradiction {
                "SALad catalog copy completed with another revision"
              };
            }

            return;
          }

          if (const auto *activating =
                std::get_if<activating_catalog_authority>(&record.state)) {
            require_transition(activating->transition, copying->transition);

            if (activating->prepared.source_revision != *revision) {
              throw catalog_authority_contradiction {
                "SALad catalog copy completed with another revision"
              };
            }

            return;
          }

          auto& current = require_state<copying_catalog_authority>(
            record, copying->transition);

          if (!current.copied_revision) {
            current.copied_revision = *revision;
          }
        }, cancellation);

        return resume_stable<target_type>(
          migration, advanced, identity, execution, cancellation);
      }

      auto source_revision = migration.drain_quiesced_source(
        copying->transition, execution, cancellation);

      if (!source_revision) {
        return resume_stable<target_type>(
          migration, observed, identity, execution, cancellation);
      }

      validate_catalog_revision(*source_revision);

      if (*copying->copied_revision != *source_revision) {
        auto advanced = update(observed, [&](auto& record) {
          auto& current = require_state<copying_catalog_authority>(
            record, copying->transition);

          if (current.copied_revision == copying->copied_revision) {
            current.copied_revision.reset();
          }
        }, cancellation);

        return resume_stable<target_type>(
          migration, advanced, identity, execution, cancellation);
      }

      auto prepared = migration.prepare_target(
        copying->transition, *source_revision, execution, cancellation);
      validate_prepared_catalog_generation(prepared);

      if (!preparation_matches(prepared, copying->transition) ||
          *copying->copied_revision != prepared.source_revision) {
        throw catalog_authority_contradiction {
          "SALad catalog target prepared another transition or source"
        };
      }

      migration.disable_source(copying->transition, execution, cancellation);

      auto advanced = update(observed, [&](auto& record) {
        if (transition_completed_by<target_type>(
              record.state, copying->transition)) {
          return;
        }

        if (const auto *fenced =
              std::get_if<fenced_catalog_authority>(&record.state)) {
          require_transition(fenced->transition, copying->transition);

          if (fenced->prepared != prepared) {
            throw catalog_authority_contradiction {
              "SALad catalog target has another prepared receipt"
            };
          }

          return;
        }

        if (const auto *activating =
              std::get_if<activating_catalog_authority>(&record.state)) {
          require_transition(activating->transition, copying->transition);

          if (activating->prepared != prepared) {
            throw catalog_authority_contradiction {
              "SALad catalog target has another prepared receipt"
            };
          }

          return;
        }

        const auto& current = require_state<copying_catalog_authority>(
          record, copying->transition);

        if (!current.copied_revision ||
            *current.copied_revision != prepared.source_revision) {
          throw catalog_authority_contradiction {
            "SALad catalog source changed while it was being fenced"
          };
        }

        record.state = fenced_catalog_authority {
          .transition = current.transition,
          .prepared = prepared
        };
      }, cancellation);

      return resume_stable<target_type>(
        migration, advanced, identity, execution, cancellation);
    }

    if (const auto *fenced =
          std::get_if<fenced_catalog_authority>(&state)) {
      require_transition<source_type, target_type>(
        fenced->transition, identity);

      auto advanced = update(observed, [&](auto& record) {
        if (transition_completed_by<target_type>(
              record.state, fenced->transition)) {
          return;
        }

        if (const auto *activating =
              std::get_if<activating_catalog_authority>(&record.state)) {
          require_transition(activating->transition, fenced->transition);

          return;
        }

        const auto& current = require_state<fenced_catalog_authority>(
          record, fenced->transition);
        record.state = activating_catalog_authority {
          .transition = current.transition,
          .prepared = current.prepared
        };
      }, cancellation);

      return resume_stable<target_type>(
        migration, advanced, identity, execution, cancellation);
    }

    if (const auto *activating =
          std::get_if<activating_catalog_authority>(&state)) {
      require_transition<source_type, target_type>(
        activating->transition, identity);
      migration.activate_target(
        activating->transition, activating->prepared,
        execution, cancellation);

      auto completed = update(observed, [&](auto& record) {
        if (transition_completed_by<target_type>(
              record.state, activating->transition)) {
          return;
        }

        const auto& current = require_state<activating_catalog_authority>(
          record, activating->transition);
        record.state = stable_catalog_authority {
          .store = current.transition.target_store,
          .generation = current.transition.target_generation,
          .last_transition = current.transition.identity
        };
      }, cancellation);

      return resume_stable<target_type>(
        migration, completed, identity, execution, cancellation);
    }

    throw std::logic_error {
      "SALad catalog authority has another transition in progress"
    };
  }
  catch (const catalog_authority_contradiction& error)
  {
    return quarantine(migration, error.what(), cancellation);
  }

  template <catalog_authority_migration MigrationT>
  [[nodiscard]] catalog_authority_status abort(
    MigrationT& migration,
    const catalog_transition_identity identity,
    const std::stop_token cancellation = {})
  try
  {
    using source_type = typename MigrationT::source_type;
    using target_type = typename MigrationT::target_type;
    const auto execution = storage.execution_epoch();

    require_identity(identity);
    require_not_cancelled(cancellation);

    const auto observed = observe_catalog_authority(storage);
    const auto& state = observed.authority.get().state;

    if (const auto *stable = std::get_if<stable_catalog_authority>(&state)) {
      if (!names_catalog_store<source_type>(stable->store) ||
          identity != stable->last_transition) {
        throw std::logic_error {
          "SALad catalog authority does not name the requested transition"
        };
      }

      return resume_stable<source_type>(
        migration, observed, identity, execution, cancellation);
    }

    if (const auto *fenced =
          std::get_if<fenced_catalog_authority>(&state)) {
      require_transition<source_type, target_type>(
        fenced->transition, identity);

      auto restored = update(observed, [&](auto& record) {
        if (const auto *stable =
              std::get_if<stable_catalog_authority>(&record.state)) {
          if (!names_catalog_store<source_type>(stable->store) ||
              identity != stable->last_transition) {
            throw std::logic_error {
              "SALad catalog authority changed during an abort"
            };
          }

          return;
        }

        if (auto *copying =
              std::get_if<copying_catalog_authority>(&record.state)) {
          require_transition(copying->transition, fenced->transition);

          if (!copying->copied_revision) {
            copying->copied_revision = fenced->prepared.source_revision;
          }

          return;
        }

        const auto& current = require_state<fenced_catalog_authority>(
          record, fenced->transition);
        record.state = copying_catalog_authority {
          .transition = current.transition,
          .copied_revision = current.prepared.source_revision
        };
      }, cancellation);

      return resume_stable<source_type>(
        migration, restored, identity, execution, cancellation);
    }

    if (const auto *copying =
          std::get_if<copying_catalog_authority>(&state)) {
      require_transition<source_type, target_type>(
        copying->transition, identity);
      migration.restore_source(
        copying->transition, execution, cancellation);

      auto restored = update(observed, [&](auto& record) {
        if (const auto *stable =
              std::get_if<stable_catalog_authority>(&record.state)) {
          if (!names_catalog_store<source_type>(stable->store) ||
              identity != stable->last_transition) {
            throw std::logic_error {
              "SALad catalog authority changed during an abort"
            };
          }

          return;
        }

        const auto& current = require_state<copying_catalog_authority>(
          record, copying->transition);
        record.state = stable_catalog_authority {
          .store = current.transition.source_store,
          .generation = current.transition.source_generation,
          .last_transition = current.transition.identity
        };
      }, cancellation);

      return resume_stable<source_type>(
        migration, restored, identity, execution, cancellation);
    }

    throw std::logic_error {
      "SALad catalog authority transition can no longer be aborted"
    };
  }
  catch (const catalog_authority_contradiction& error)
  {
    return quarantine(migration, error.what(), cancellation);
  }

  template <catalog_authority_migration MigrationT>
  [[nodiscard]] catalog_authority_status quarantine(
    MigrationT& migration,
    std::string reason,
    const std::stop_token cancellation = {})
  {
    const auto execution = storage.execution_epoch();

    require_not_cancelled(cancellation);
    const auto observed = observe_catalog_authority(storage);

    if (std::holds_alternative<quarantined_catalog_authority>(
          observed.authority.get().state)) {
      return status_for(observed);
    }

    auto proposed = observed.authority.get();
    proposed.state = quarantined_catalog_authority {
      .previous = nonquarantined(proposed.state),
      .reason = reason
    };
    validate_catalog_authority_record(proposed);

    // Central quarantine is durable only after every possible sink is off:
    migration.disable_sinks(execution, cancellation);

    auto quarantined = update(observed, [&](auto& record) {
      if (std::holds_alternative<quarantined_catalog_authority>(
            record.state)) {
        return;
      }

      record.state = quarantined_catalog_authority {
        .previous = nonquarantined(record.state),
        .reason = reason
      };
    }, cancellation);

    return status_for(quarantined);
  }

 private:
  static nonquarantined_catalog_authority nonquarantined(
    const catalog_authority_state& state)
  {
    return std::visit([](const auto& value)
        -> nonquarantined_catalog_authority {
      using value_type = std::remove_cvref_t<decltype(value)>;

      if constexpr (!std::same_as<value_type,
                                  quarantined_catalog_authority>) {
        return value;
      }

      throw std::logic_error {
        "SALad catalog authority is already quarantined"
      };
    }, state);
  }

  static void require_identity(const catalog_transition_identity identity)
  {
    if (0 == identity.value) {
      throw std::invalid_argument {
        "SALad catalog authority requires a nonzero transition identity"
      };
    }
  }

  static void require_not_cancelled(const std::stop_token cancellation)
  {
    if (cancellation.stop_requested()) {
      throw std::system_error {
        std::make_error_code(std::errc::operation_canceled),
        "SALad catalog authority operation"
      };
    }
  }

  static void require_transition(
    const catalog_authority_transition& transition,
    const catalog_transition_identity identity)
  {
    if (identity != transition.identity) {
      throw std::logic_error {
        "SALad catalog authority names another transition"
      };
    }
  }

  template <catalog_store SourceT, catalog_store TargetT>
  static void require_transition(
    const catalog_authority_transition& transition,
    const catalog_transition_identity identity)
  {
    require_transition(transition, identity);

    if (!names_catalog_store<SourceT>(transition.source_store) ||
        !names_catalog_store<TargetT>(transition.target_store)) {
      throw std::logic_error {
        "SALad catalog authority names another store transition"
      };
    }
  }

  static void require_transition(
    const catalog_authority_transition& transition,
    const catalog_authority_transition& expected)
  {
    if (expected != transition) {
      throw catalog_authority_contradiction {
        "SALad catalog authority has conflicting transition evidence"
      };
    }
  }

  template <catalog_store SourceT, catalog_store TargetT>
  static catalog_authority_transition transition_to(
    const stable_catalog_authority& stable,
    const catalog_transition_identity identity)
  {
    if (!names_catalog_store<SourceT>(stable.store) ||
        identity.value <= stable.last_transition.value) {
      throw std::logic_error {
        "SALad catalog authority transition identity is stale"
      };
    }

    catalog_authority_transition transition {
      .identity = identity,
      .source_store = catalog_store_id_for<SourceT>(),
      .target_store = catalog_store_id_for<TargetT>(),
      .source_generation = stable.generation,
      .target_generation = {1 + stable.generation.value}
    };
    validate_catalog_authority_transition(transition);

    return transition;
  }

  template <catalog_store StoreT>
  static const stable_catalog_authority& require_stable(
    const catalog_authority_record& authority,
    const catalog_transition_identity identity)
  {
    const auto *const stable =
      std::get_if<stable_catalog_authority>(&authority.state);

    if (nullptr == stable || !names_catalog_store<StoreT>(stable->store) ||
        identity.value <= stable->last_transition.value) {
      throw std::logic_error {
        "SALad catalog authority changed before a transition began"
      };
    }

    return *stable;
  }

  template <catalog_store StoreT>
  static bool transition_completed_by(
    const catalog_authority_state& state,
    const catalog_authority_transition& transition)
  {
    const auto *const stable =
      std::get_if<stable_catalog_authority>(&state);

    return nullptr != stable && names_catalog_store<StoreT>(stable->store) &&
           transition.target_generation == stable->generation &&
           transition.identity == stable->last_transition;
  }

  static bool transition_belongs_to(
    const catalog_authority_state& state,
    const catalog_authority_transition& transition)
  {
    if (const auto *stable = std::get_if<stable_catalog_authority>(&state)) {
      return stable->store == transition.target_store &&
             stable->generation == transition.target_generation &&
             stable->last_transition == transition.identity;
    }

    return std::visit([&transition](const auto& current) {
      using state_type = std::remove_cvref_t<decltype(current)>;

      if constexpr (std::same_as<state_type, copying_catalog_authority> ||
                    std::same_as<state_type, fenced_catalog_authority> ||
                    std::same_as<state_type, activating_catalog_authority>) {
        require_transition(current.transition, transition);

        return true;
      }

      return false;
    }, state);
  }

  template <typename StateT>
  static StateT& require_state(
    catalog_authority_record& authority,
    const catalog_authority_transition& transition)
  {
    auto *const state = std::get_if<StateT>(&authority.state);

    if (nullptr == state) {
      throw catalog_authority_contradiction {
        "SALad catalog authority changed during an operation"
      };
    }

    require_transition(state->transition, transition);

    return *state;
  }

  template <catalog_store StoreT, typename MigrationT>
  static catalog_authority_status resume_stable(
    MigrationT& migration,
    const catalog_authority_observation& observation,
    const catalog_transition_identity identity,
    const catalog_execution_epoch execution,
    const std::stop_token cancellation)
  {
    if (const auto *stable = std::get_if<stable_catalog_authority>(
          &observation.authority.get().state);
        nullptr != stable && names_catalog_store<StoreT>(stable->store)) {
      if (identity != stable->last_transition) {
        throw std::logic_error {
          "SALad catalog authority completed another transition"
        };
      }

      migration.resume(
        catalog_authority_binding<StoreT> {
          .generation = stable->generation
        },
        identity, execution, cancellation);
    }

    return status_for(observation);
  }

  catalog_authority_observation update(
    const catalog_authority_observation& initial,
    auto&& transition,
    const std::stop_token cancellation)
  {
    auto current = initial.authority.get();
    auto object_version = initial.object_version;
    auto attempts = std::size_t {0};

    for (;;) {
      require_not_cancelled(cancellation);

      auto next = current;
      transition(next);

      if (next == current) {
        return {
          .authority = validated::catalog_authority::from(current),
          .object_version = object_version
        };
      }

      if (maximum_commit_attempts == attempts) {
        throw std::runtime_error {
          "SALad catalog authority exceeded its conflict retry limit"
        };
      }

      ++attempts;
      auto authority = validated::catalog_authority::from(next);
      const auto committed = storage.commit_catalog_authority(
        object_version, authority);

      if (committed) {
        return {
          .authority = authority,
          .object_version = *committed
        };
      }

      const auto observed = observe_catalog_authority(storage);
      current = observed.authority.get();
      object_version = observed.object_version;

      if (std::holds_alternative<quarantined_catalog_authority>(
            current.state)) {
        return observed;
      }
    }
  }
};

} // namespace rgw::salad::operation
