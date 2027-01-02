"""Maintain the cephadm rule from both cephadm and the package scriptlets."""

import argparse
import enum
import fcntl
import logging
import os
import stat
import tempfile
from pathlib import Path
from typing import Optional


class Action(enum.Enum):
    CEPHADM = 'cephadm'
    PACKAGE = 'package'
    REMOVE_CEPHADM = 'remove-cephadm'
    REMOVE_OWNER = 'remove-owner'
    CLEANUP = 'cleanup'


class OwnershipError(Exception):
    """The administrator must resolve ambiguous or overlapping rules."""


LOG_FILE = Path('/var/log/ceph/cephadm.log')
# An older cephadm only checks whether its file exists.
PACKAGE_MARKER = (
    b'# cephadm.log is rotated by the packaged /var/log/ceph/*.log rule.\n'
)

# Compare complete rule bytes, including historical changes to the final newline.
_HISTORICAL_PREFIX = b"""# created by cephadm
/var/log/ceph/cephadm.log {
    rotate 7
    daily
    compress
    missingok
    notifempty
"""
_HISTORICAL_WITH_SU = _HISTORICAL_PREFIX + b'    su root root\n}'
DEFAULT = _HISTORICAL_WITH_SU
_GENERATED = (
    _HISTORICAL_PREFIX + b'}\n',
    _HISTORICAL_WITH_SU + b'\n',
    DEFAULT,
    PACKAGE_MARKER,
)


def _package_rule(directory: Path) -> Optional[Path]:
    owner = None
    for name in ('ceph-common', 'ceph'):
        path = directory / name
        try:
            if stat.S_ISREG(path.stat().st_mode):
                with path.open('rb') as config:
                    # An empty or comment-only conffile disables the rule.
                    header = next(
                        (
                            s
                            for s in map(bytes.strip, config)
                            if s and not s.startswith(b'#')
                        ),
                        b'',
                    )
            else:
                header = None
        except FileNotFoundError:
            continue
        if header == b'':
            continue
        if header is None or header.split() not in (
            [b'/var/log/ceph/*.log', b'{'],
            [b'/var/log/ceph/cephadm.log', b'{'],
        ):
            standalone = directory / 'cephadm'
            state = (
                'exists and was preserved'
                if os.path.lexists(standalone)
                else 'is absent'
            )
            raise OwnershipError(
                f'Cannot determine whether {path} rotates {LOG_FILE}. '
                f'{standalone} {state}. If the package owns this log, use the '
                'standard wildcard or explicit cephadm.log stanza. Otherwise move '
                f'unrelated rules to another file and leave {path} comment-only. '
                'Verify exactly one rule covers the log, then retry.'
            )
        if owner is not None:
            raise OwnershipError(
                f'Both {owner} and {path} rotate {LOG_FILE}. Keep one rule and retry.'
            )
        owner = path
    return owner


def _write_rule(path: Path, content: bytes, *, create: bool) -> bool:
    """Return False if another writer created the previously absent rule."""
    with tempfile.NamedTemporaryFile(
        dir=str(path.parent), prefix='.cephadm-', suffix='~', delete=False
    ) as tmp:
        try:
            tmp.write(content)
            tmp.flush()
            os.fchmod(tmp.fileno(), 0o644)
            os.fsync(tmp.fileno())
            if create:
                try:
                    os.link(tmp.name, path)
                except FileExistsError:
                    return False
            else:
                os.replace(tmp.name, path)
        finally:
            if os.path.exists(tmp.name):
                os.unlink(tmp.name)
    return True


def _reconcile(
    directory: Path,
    action: Action,
    log_file: Path,
    directory_fd: int,
    *,
    retry_after_create: bool = False,
) -> None:
    path = directory / 'cephadm'
    owner = _package_rule(directory)
    try:
        regular = stat.S_ISREG(path.lstat().st_mode)
        current = path.read_bytes() if regular else b''
    except FileNotFoundError:
        current = None

    if current is not None and current not in _GENERATED:
        if retry_after_create or action in (
            Action.CLEANUP,
            Action.REMOVE_CEPHADM,
            Action.REMOVE_OWNER,
        ):
            logging.getLogger().warning(
                'Preserving locally configured %s. Verify exactly one rule in %s rotates %s.',
                path,
                directory,
                LOG_FILE,
            )
        elif (
            owner
            and regular
            and all(
                not line.strip() or line.lstrip().startswith(b'#')
                for line in current.splitlines()
            )
        ):
            # A local comment-only file leaves the packaged rule in control.
            return
        elif owner or not path.is_file():
            raise OwnershipError(
                f'Preserving locally configured {path}. Review it and '
                f'{owner or "its symlink target"} and ensure exactly one rule covers {LOG_FILE}.'
            )
        return

    desired: Optional[bytes]
    if owner:
        desired = PACKAGE_MARKER
    elif action == Action.CEPHADM:
        desired = DEFAULT
    elif action == Action.CLEANUP:
        desired = None
    elif (
        action == Action.PACKAGE
        and current != PACKAGE_MARKER
        and not log_file.exists()
    ):
        return
    else:
        # RPM erase can leave a live log, even after the executable is gone.
        desired = DEFAULT if log_file.exists() else None

    if desired == current:
        return
    if desired is None:
        path.unlink()
    elif not _write_rule(path, desired, create=current is None):
        if retry_after_create:
            raise OwnershipError(
                f'{path} was created again during reconciliation. '
                f'Verify exactly one rule covers {LOG_FILE}.'
            )
        # Older cephadm does not take this lock. Inspect its new file once.
        _reconcile(
            directory, action, log_file, directory_fd, retry_after_create=True
        )
        return
    os.fsync(directory_fd)


def reconcile(
    directory: Path, action: Action, log_file: Path = LOG_FILE
) -> None:
    if action in (Action.CEPHADM, Action.PACKAGE):
        directory.mkdir(mode=0o755, parents=True, exist_ok=True)
    try:
        fd = os.open(str(directory), os.O_DIRECTORY)
    except FileNotFoundError:
        if (
            action
            in (Action.CLEANUP, Action.REMOVE_CEPHADM, Action.REMOVE_OWNER)
            and not log_file.exists()
        ):
            return
        raise
    try:
        # All patched writers share this lock without creating another entry
        # in the directory that logrotate scans.
        fcntl.flock(fd, fcntl.LOCK_EX)
        _reconcile(directory, action, log_file, fd)
    finally:
        os.close(fd)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=[a.value for a in Action])
    parser.add_argument('directory', type=Path)
    parser.add_argument('log_file', type=Path, nargs='?', default=LOG_FILE)
    args = parser.parse_args()
    action = Action(args.action)
    try:
        reconcile(args.directory, action, args.log_file)
    except OwnershipError as err:
        logging.warning(
            'cephadm logrotate: %s Check with logrotate --debug /etc/logrotate.conf. '
            'After adjusting the rules, run cephadm or reinstall the owner package.',
            err,
        )
    except OSError as err:
        if action in (Action.CEPHADM, Action.PACKAGE):
            parser.exit(1, f'cephadm logrotate: {err}\n')
        logging.warning(
            'cephadm logrotate: %s. Verify rotation of %s in %s after removal.',
            err,
            args.log_file,
            args.directory,
        )
