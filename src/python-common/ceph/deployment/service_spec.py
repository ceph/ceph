import fnmatch
import os
import re
import enum
import shlex
from enum import Enum
from collections import OrderedDict
from contextlib import contextmanager
from functools import wraps
from ipaddress import (
    IPv4Network,
    IPv6Network,
    ip_address,
    ip_interface,
    ip_network,
)
from typing import (
    Any,
    Callable,
    Dict,
    Iterable,
    Iterator,
    List,
    Mapping,
    NamedTuple,
    Optional,
    Type,
    TypeVar,
    Union,
    cast,
    TypedDict,
    Literal
)

import yaml

from ceph.deployment.hostspec import (
    HostSpec,
    SpecValidationError,
    normalize_hostname,
    assert_valid_host,
)
from ceph.deployment.utils import unwrap_ipv6, valid_addr, verify_non_negative_int
from ceph.deployment.utils import verify_positive_int, verify_non_negative_number
from ceph.deployment.utils import verify_boolean, verify_enum, verify_int, verify_non_empty_string
from ceph.deployment.utils import verify_size_with_units, validate_port, validate_unique_ports, \
    validate_ip
from ceph.deployment.utils import verify_dir_path
from ceph.cephadm.d3n_types import D3NCacheSpec, D3NCacheError
from ceph.utils import is_hex
from ceph.smb import constants as smbconst
from ceph.smb import network as smbnet

ServiceSpecT = TypeVar('ServiceSpecT', bound='ServiceSpec')
FuncT = TypeVar('FuncT', bound=Callable)


class TLSBlock(TypedDict, total=False):
    ssl: bool
    certificate_source: str
    ssl_cert: str
    ssl_key: str
    custom_sans: List[str]


class RequiresCertificatesEntry(TypedDict):
    user_cert_allowed: bool
    scope: Literal['service', 'host', 'global']
    requires_ca_cert: bool


class CertificateSource(Enum):
    """
    Describes the source of the certificate used by cephadm:

    - INLINE: Certificate is embedded inline in the spec.
    - REFEFRENCE: Certificate is provided by the user through the certmgr.
    - CEPHADM_SIGNED: Certificate is generated and signed by cephadm (via certmgr).
    """
    INLINE = "inline"
    REFERENCE = "reference"
    CEPHADM_SIGNED = "cephadm-signed"


class MonitorCertSource(Enum):
    """
    - REUSE_SERVICE_CERT: Use Service cert for monitoring
    """
    INLINE = CertificateSource.INLINE.value
    REFERENCE = CertificateSource.REFERENCE.value
    CEPHADM_SIGNED = CertificateSource.CEPHADM_SIGNED.value
    REUSE_SERVICE_CERT = "reuse_service_cert"


def handle_type_error(method: FuncT) -> FuncT:
    @wraps(method)
    def inner(cls: Any, *args: Any, **kwargs: Any) -> Any:
        try:
            return method(cls, *args, **kwargs)
        except (TypeError, AttributeError) as e:
            error_msg = '{}: {}'.format(cls.__name__, e)
            raise SpecValidationError(error_msg)
    return cast(FuncT, inner)


class YamlLiteralString(str):
    """
    Class used as marker for yaml representer to properly format
    multi-line strings for yaml export
    """
    @staticmethod
    def represent_as_literal(dumper: 'yaml.SafeDumper', data: str) -> Any:
        return dumper.represent_scalar('tag:yaml.org,2002:str', data, style='|')


yaml.add_representer(YamlLiteralString, YamlLiteralString.represent_as_literal)


class HostPlacementSpec(NamedTuple):
    hostname: str
    network: str
    name: str

    def __str__(self) -> str:
        res = ''
        res += self.hostname
        if self.network:
            res += ':' + self.network
        if self.name:
            res += '=' + self.name
        return res

    @classmethod
    @handle_type_error
    def from_json(cls, data: Union[dict, str]) -> 'HostPlacementSpec':
        if isinstance(data, str):
            return cls.parse(data)
        if isinstance(data, dict):
            return cls(
                normalize_hostname(data.get('hostname', '')),
                data.get('network', ''),
                data.get('name', '')
            )
        return cls(**data)

    def to_json(self) -> str:
        return str(self)

    @classmethod
    def parse(cls, host, require_network=True):
        # type: (str, bool) -> HostPlacementSpec
        """
        Split host into host, network, and (optional) daemon name parts.  The network
        part can be an IP, CIDR, or ceph addrvec like '[v2:1.2.3.4:3300,v1:1.2.3.4:6789]'.
        e.g.,
          "myhost"
          "myhost=name"
          "myhost:1.2.3.4"
          "myhost:1.2.3.4=name"
          "myhost:1.2.3.0/24"
          "myhost:1.2.3.0/24=name"
          "myhost:[v2:1.2.3.4:3000]=name"
          "myhost:[v2:1.2.3.4:3000,v1:1.2.3.4:6789]=name"
        """
        # Matches from start to : or = or until end of string
        host_re = r'^(.*?)(:|=|$)'
        # Matches from : to = or until end of string
        ip_re = r':(.*?)(=|$)'
        # Matches from = to end of string
        name_re = r'=(.*?)$'

        # assign defaults
        host_spec = cls('', '', '')

        match_host = re.search(host_re, host)
        if match_host:
            # Lowercase for case-insensitive matching
            host_spec = host_spec._replace(hostname=normalize_hostname(match_host.group(1)))

        name_match = re.search(name_re, host)
        if name_match:
            host_spec = host_spec._replace(name=name_match.group(1))

        ip_match = re.search(ip_re, host)
        if ip_match:
            host_spec = host_spec._replace(network=ip_match.group(1))

        if not require_network:
            return host_spec

        networks = list()  # type: List[str]
        network = host_spec.network
        # in case we have [v2:1.2.3.4:3000,v1:1.2.3.4:6478]
        if ',' in network:
            networks = [x for x in network.split(',')]
        else:
            if network != '':
                networks.append(network)

        for network in networks:
            # only if we have versioned network configs
            if network.startswith('v') or network.startswith('[v'):
                # if this is ipv6 we can't just simply split on ':' so do
                # a split once and rsplit once to leave us with just ipv6 addr
                network = network.split(':', 1)[1]
                network = network.rsplit(':', 1)[0]
            try:
                # if subnets are defined, also verify the validity
                if '/' in network:
                    ip_network(network)
                else:
                    ip_address(unwrap_ipv6(network))
            except ValueError as e:
                try:
                    port_val = int(host_spec.network)
                except ValueError:
                    port_val = None
                if port_val not in (None, 0):
                    validate_port(port_val, 'rgw_frontend_port')
                raise e

        if not require_network:
            return host_spec

        host_spec.validate()
        return host_spec

    def validate(self) -> None:
        assert_valid_host(self.hostname)


HostPatternType = Union[str, None, Dict[str, Union[str, bool, None]], "HostPattern"]


class PatternType(enum.Enum):
    fnmatch = 'fnmatch'
    regex = 'regex'


class HostPattern():
    def __init__(self,
                 pattern: Optional[str] = None,
                 pattern_type: PatternType = PatternType.fnmatch) -> None:
        if pattern and pattern_type == PatternType.fnmatch:
            pattern = pattern.lower()
        self.pattern: Optional[str] = pattern
        self.pattern_type: PatternType = pattern_type
        self.compiled_regex = None
        if self.pattern_type == PatternType.regex and self.pattern:
            self.compiled_regex = re.compile(self.pattern, re.IGNORECASE)

    def filter_hosts(self, hosts: List[str]) -> List[str]:
        if not self.pattern:
            return []
        if not self.pattern_type or self.pattern_type == PatternType.fnmatch:
            # Case-insensitive fnmatch comparison
            pattern_lower = self.pattern.lower()
            return [h for h in hosts if fnmatch.fnmatch(h.lower(), pattern_lower)]
        elif self.pattern_type == PatternType.regex:
            if not self.compiled_regex:
                self.compiled_regex = re.compile(self.pattern, re.IGNORECASE)
            return [h for h in hosts if re.match(self.compiled_regex, h)]
        raise SpecValidationError(f'Got unexpected pattern_type: {self.pattern_type}')

    @classmethod
    def to_host_pattern(cls, arg: HostPatternType) -> "HostPattern":
        if arg is None:
            return cls()
        elif isinstance(arg, str):
            return cls(arg)
        elif isinstance(arg, cls):
            return arg
        elif isinstance(arg, dict):
            if 'pattern' not in arg:
                raise SpecValidationError("Got dict for host pattern "
                                          f"with no pattern field: {arg}")
            pattern = arg['pattern']
            if not pattern:
                raise SpecValidationError("Got dict for host pattern"
                                          f"with empty pattern: {arg}")
            assert isinstance(pattern, str)
            if 'pattern_type' in arg:
                pattern_type = arg['pattern_type']
                if not pattern_type or pattern_type == 'fnmatch':
                    return cls(pattern, pattern_type=PatternType.fnmatch)
                elif pattern_type == 'regex':
                    return cls(pattern, pattern_type=PatternType.regex)
                else:
                    raise SpecValidationError("Got dict for host pattern "
                                              f"with unknown pattern type: {arg}")
            return cls(pattern)
        raise SpecValidationError(f"Cannot convert {type(arg)} object to HostPattern")

    def __eq__(self, other: Any) -> bool:
        try:
            other_hp = self.to_host_pattern(other)
        except SpecValidationError:
            return False
        return self.pattern == other_hp.pattern and self.pattern_type == other_hp.pattern_type

    def pretty_str(self) -> str:
        # Placement specs must be able to be converted between the Python object
        # representation and a pretty str both ways. So we need a corresponding
        # function for HostPattern to convert it to a pretty str that we can
        # convert back later.
        res = self.pattern if self.pattern else ''
        if self.pattern_type == PatternType.regex:
            res = 'regex:' + res
        return res

    @classmethod
    def from_pretty_str(cls, val: str) -> "HostPattern":
        if 'regex:' in val:
            return cls(val[6:], pattern_type=PatternType.regex)
        else:
            return cls(val)

    def __repr__(self) -> str:
        return f'HostPattern(pattern=\'{self.pattern}\', pattern_type={str(self.pattern_type)})'

    def to_json(self) -> Union[str, Dict[str, Any], None]:
        if self.pattern_type and self.pattern_type != PatternType.fnmatch:
            return {
                'pattern': self.pattern,
                'pattern_type': self.pattern_type.name
            }
        return self.pattern

    @classmethod
    def from_json(self, val: Dict[str, Any]) -> "HostPattern":
        return self.to_host_pattern(val)

    def __bool__(self) -> bool:
        if self.pattern:
            return True
        return False


class PlacementSpec(object):
    """
    For APIs that need to specify a host subset
    """

    def __init__(self,
                 label: Optional[str] = None,
                 hosts: Union[List[str], List[HostPlacementSpec], None] = None,
                 count: Optional[int] = None,
                 count_per_host: Optional[int] = None,
                 host_pattern: HostPatternType = None,
                 ):
        # type: (...) -> None
        self.label = label
        self.hosts = []  # type: List[HostPlacementSpec]

        if hosts:
            self.set_hosts(hosts)

        self.count = count  # type: Optional[int]
        self.count_per_host = count_per_host   # type: Optional[int]

        #: fnmatch patterns to select hosts. Can also be a single host.
        self.host_pattern: HostPattern = HostPattern.to_host_pattern(host_pattern)

        self.validate()

    def is_empty(self) -> bool:
        return (
            self.label is None
            and not self.hosts
            and not self.host_pattern
            and self.count is None
            and self.count_per_host is None
        )

    def __eq__(self, other: Any) -> bool:
        if isinstance(other, PlacementSpec):
            return self.label == other.label \
                   and self.hosts == other.hosts \
                   and self.count == other.count \
                   and self.host_pattern == other.host_pattern \
                   and self.count_per_host == other.count_per_host
        return NotImplemented

    def set_hosts(self, hosts: Union[List[str], List[HostPlacementSpec]]) -> None:
        # To backpopulate the .hosts attribute when using labels or count
        # in the orchestrator backend.
        if all(isinstance(h, HostPlacementSpec) for h in hosts):
            # All items are HostPlacementSpec, normalize directly.
            host_specs = cast(List[HostPlacementSpec], hosts)
            self.hosts = [
                HostPlacementSpec(
                    normalize_hostname(h.hostname),
                    h.network,
                    h.name,
                )
                for h in host_specs
            ]
        else:
            # Otherwise, parse from strings
            self.hosts = [
                HostPlacementSpec.parse(h, require_network=False)  # type: ignore
                for h in hosts if h
            ]

    # deprecated
    def filter_matching_hosts(self, _get_hosts_func: Callable) -> List[str]:
        return self.filter_matching_hostspecs(_get_hosts_func(as_hostspec=True))

    def filter_matching_hostspecs(self, hostspecs: Iterable[HostSpec]) -> List[str]:
        if self.hosts:
            all_hosts = [hs.hostname for hs in hostspecs]
            return [h.hostname for h in self.hosts if h.hostname in all_hosts]
        if self.label:
            all_hosts = [hs.hostname for hs in hostspecs if self.label in hs.labels]
        else:
            all_hosts = [hs.hostname for hs in hostspecs]
        if self.host_pattern:
            return self.host_pattern.filter_hosts(all_hosts)
        return all_hosts

    def get_target_count(self, hostspecs: Iterable[HostSpec]) -> int:
        if self.count:
            return self.count
        return len(self.filter_matching_hostspecs(hostspecs)) * (self.count_per_host or 1)

    def pretty_str(self) -> str:
        """
        >>> #doctest: +SKIP
        ... ps = PlacementSpec(...)  # For all placement specs:
        ... PlacementSpec.from_string(ps.pretty_str()) == ps
        """
        kv = []
        if self.hosts:
            kv.append(';'.join([str(h) for h in self.hosts]))
        if self.count:
            kv.append('count:%d' % self.count)
        if self.count_per_host:
            kv.append('count-per-host:%d' % self.count_per_host)
        if self.label:
            kv.append('label:%s' % self.label)
        if self.host_pattern:
            kv.append(self.host_pattern.pretty_str())
        return ';'.join(kv)

    def __repr__(self) -> str:
        kv = []
        if self.count:
            kv.append('count=%d' % self.count)
        if self.count_per_host:
            kv.append('count_per_host=%d' % self.count_per_host)
        if self.label:
            kv.append('label=%s' % repr(self.label))
        if self.hosts:
            kv.append('hosts={!r}'.format(self.hosts))
        if self.host_pattern:
            kv.append('host_pattern={!r}'.format(self.host_pattern))
        return "PlacementSpec(%s)" % ', '.join(kv)

    @classmethod
    @handle_type_error
    def from_json(cls, data: dict) -> 'PlacementSpec':
        c = data.copy()
        hosts = c.get('hosts', [])
        if hosts:
            c['hosts'] = []
            for host in hosts:
                c['hosts'].append(HostPlacementSpec.from_json(host))
        _cls = cls(**c)
        _cls.validate()
        return _cls

    def to_json(self) -> dict:
        r: Dict[str, Any] = {}
        if self.label:
            r['label'] = self.label
        if self.hosts:
            r['hosts'] = [host.to_json() for host in self.hosts]
        if self.count:
            r['count'] = self.count
        if self.count_per_host:
            r['count_per_host'] = self.count_per_host
        if self.host_pattern:
            r['host_pattern'] = self.host_pattern.to_json()
        return r

    def validate(self) -> None:
        if self.hosts and self.label:
            # TODO: a less generic Exception
            raise SpecValidationError('Host and label are mutually exclusive')
        if self.count is not None:
            try:
                intval = int(self.count)
            except (ValueError, TypeError):
                raise SpecValidationError("num/count must be a numeric value")
            if self.count != intval:
                raise SpecValidationError("num/count must be an integer value")
            if self.count < 1:
                raise SpecValidationError("num/count must be >= 1")
        if self.count_per_host is not None:
            try:
                intval = int(self.count_per_host)
            except (ValueError, TypeError):
                raise SpecValidationError("count-per-host must be a numeric value")
            if self.count_per_host != intval:
                raise SpecValidationError("count-per-host must be an integer value")
            if self.count_per_host < 1:
                raise SpecValidationError("count-per-host must be >= 1")
        if self.count_per_host is not None and not (
                self.label
                or self.hosts
                or self.host_pattern
        ):
            raise SpecValidationError(
                "count-per-host must be combined with label or hosts or host_pattern"
            )
        if self.count is not None and self.count_per_host is not None:
            raise SpecValidationError("cannot combine count and count-per-host")
        if (
                self.count_per_host is not None
                and self.hosts
                and any([hs.network or hs.name for hs in self.hosts])
        ):
            raise SpecValidationError(
                "count-per-host cannot be combined explicit placement with names or networks"
            )
        if self.host_pattern:
            # if we got an invalid type for the host_pattern, it would have
            # triggered a SpecValidationError when attemptying to convert it
            # to a HostPattern type, so no type checking is needed here.
            if self.hosts:
                raise SpecValidationError('cannot combine host patterns and hosts')

        for h in self.hosts:
            h.validate()

    @classmethod
    def from_string(cls, arg):
        # type: (Optional[str]) -> PlacementSpec
        """
        A single integer is parsed as a count:

        >>> PlacementSpec.from_string('3')
        PlacementSpec(count=3)

        A list of names is parsed as host specifications:

        >>> PlacementSpec.from_string('host1 host2')
        PlacementSpec(hosts=[HostPlacementSpec(hostname='host1', network='', name=''), HostPlacemen\
tSpec(hostname='host2', network='', name='')])

        You can also prefix the hosts with a count as follows:

        >>> PlacementSpec.from_string('2 host1 host2')
        PlacementSpec(count=2, hosts=[HostPlacementSpec(hostname='host1', network='', name=''), Hos\
tPlacementSpec(hostname='host2', network='', name='')])

        You can specify labels using `label:<label>`

        >>> PlacementSpec.from_string('label:mon')
        PlacementSpec(label='mon')

        Labels also support a count:

        >>> PlacementSpec.from_string('3 label:mon')
        PlacementSpec(count=3, label='mon')

        You can specify a regex to match with `regex:<regex>`

        >>> PlacementSpec.from_string('regex:Foo[0-9]|Bar[0-9]')
        PlacementSpec(host_pattern=HostPattern(pattern='Foo[0-9]|Bar[0-9]', \
pattern_type=PatternType.regex))

        fnmatch is the default for a single string if "regex:" is not provided:

        >>> PlacementSpec.from_string('data[1-3]')
        PlacementSpec(host_pattern=HostPattern(pattern='data[1-3]', \
pattern_type=PatternType.fnmatch))

        >>> PlacementSpec.from_string(None)
        PlacementSpec()
        """
        if arg is None or not arg:
            strings = []
        elif isinstance(arg, str):
            if ' ' in arg:
                strings = arg.split(' ')
            elif ';' in arg:
                strings = arg.split(';')
            elif ',' in arg and '[' not in arg:
                # FIXME: this isn't quite right.  we want to avoid breaking
                # a list of mons with addrvecs... so we're basically allowing
                # , most of the time, except when addrvecs are used.  maybe
                # ok?
                strings = arg.split(',')
            else:
                strings = [arg]
        else:
            raise SpecValidationError('invalid placement %s' % arg)

        count = None
        count_per_host = None
        if strings:
            try:
                count = int(strings[0])
                strings = strings[1:]
            except ValueError:
                pass
        for s in strings:
            if s.startswith('count:'):
                try:
                    count = int(s[len('count:'):])
                    strings.remove(s)
                    break
                except ValueError:
                    pass
        for s in strings:
            if s.startswith('count-per-host:'):
                try:
                    count_per_host = int(s[len('count-per-host:'):])
                    strings.remove(s)
                    break
                except ValueError:
                    pass

        advanced_hostspecs = [h for h in strings if
                              (':' in h or '=' in h or not any(c in '[]?*:=' for c in h)) and
                              'label:' not in h and
                              'regex:' not in h]
        for a_h in advanced_hostspecs:
            strings.remove(a_h)

        labels = [x for x in strings if 'label:' in x]
        if len(labels) > 1:
            raise SpecValidationError('more than one label provided: {}'.format(labels))
        for lbl in labels:
            strings.remove(lbl)
        label = labels[0][6:] if labels else None

        host_patterns = strings
        host_pattern: Optional[HostPattern] = None
        if len(host_patterns) > 1:
            raise SpecValidationError(
                'more than one host pattern provided: {}'.format(host_patterns))
        if host_patterns:
            # host_patterns is a list not > 1, and not empty, so we should
            # be guaranteed just a single string here
            host_pattern = HostPattern.from_pretty_str(host_patterns[0])

        ps = PlacementSpec(count=count,
                           count_per_host=count_per_host,
                           hosts=advanced_hostspecs,
                           label=label,
                           host_pattern=host_pattern)
        return ps


_service_spec_from_json_validate = True


class CustomConfig:
    """
    Class to specify custom config files to be mounted in daemon's container
    """

    _fields = ['content', 'mount_path']

    def __init__(self, content: str, mount_path: str) -> None:
        self.content: str = content
        self.mount_path: str = mount_path
        self.validate()

    def to_json(self) -> Dict[str, Any]:
        return {
            'content': self.content,
            'mount_path': self.mount_path,
        }

    @classmethod
    def from_json(cls, data: Dict[str, Any]) -> "CustomConfig":
        for k in cls._fields:
            if k not in data:
                raise SpecValidationError(f'CustomConfig must have "{k}" field')
        for k in data.keys():
            if k not in cls._fields:
                raise SpecValidationError(f'CustomConfig got unknown field "{k}"')
        return cls(**data)

    @property
    def filename(self) -> str:
        return os.path.basename(self.mount_path)

    def __eq__(self, other: Any) -> bool:
        if isinstance(other, CustomConfig):
            return (
                self.content == other.content
                and self.mount_path == other.mount_path
            )
        return NotImplemented

    def __repr__(self) -> str:
        return f'CustomConfig({self.mount_path})'

    def validate(self) -> None:
        if not isinstance(self.content, str):
            raise SpecValidationError(
                    f'CustomConfig content must be a string. Got {type(self.content)}')
        if not isinstance(self.mount_path, str):
            raise SpecValidationError(
                    f'CustomConfig content must be a string. Got {type(self.mount_path)}')


@contextmanager
def service_spec_allow_invalid_from_json() -> Iterator[None]:
    """
    I know this is evil, but unfortunately `ceph orch ls`
    may return invalid OSD specs for OSDs not associated to
    and specs. If you have a better idea, please!
    """
    global _service_spec_from_json_validate
    _service_spec_from_json_validate = False
    yield
    _service_spec_from_json_validate = True


class ArgumentSpec:
    """The ArgumentSpec type represents an argument that can be
    passed to an underyling subsystem, like a container engine or
    another command line tool.

    The ArgumentSpec aims to be backwards compatible with the previous
    form of argument, a single string. The string was always assumed
    to be indentended to be split on spaces. For example:
    `--cpus 8` becomes `["--cpus", "8"]`. This type is converted from
    either a string or an json/yaml object. In the object form you
    can choose if the string part should be split so an argument like
    `--migrate-from=//192.168.5.22/My Documents` can be expressed.
    """
    _fields = ['argument', 'split']

    class OriginalType(enum.Enum):
        OBJECT = 0
        STRING = 1

    def __init__(
        self,
        argument: str,
        split: bool = False,
        *,
        origin: OriginalType = OriginalType.OBJECT,
    ) -> None:
        self.argument = argument
        self.split = bool(split)
        # origin helps with round-tripping between inputs that
        # are simple strings or objects (dicts)
        self._origin = origin
        self.validate()

    def to_json(self) -> Union[str, Dict[str, Any]]:
        """Return a json-safe represenation of the ArgumentSpec."""
        if self._origin == self.OriginalType.STRING:
            return self.argument
        return {
            'argument': self.argument,
            'split': self.split,
        }

    def to_args(self) -> List[str]:
        """Convert this ArgumentSpec into a list of arguments suitable for
        adding to an argv-style command line.
        """
        if not self.split:
            return [self.argument]
        return [part for part in self.argument.split(" ") if part]

    def __eq__(self, other: Any) -> bool:
        if isinstance(other, ArgumentSpec):
            return (
                self.argument == other.argument
                and self.split == other.split
            )
        if isinstance(other, object):
            # This is a workaround for silly ceph mgr object/type identity
            # mismatches due to multiple python interpreters in use.
            try:
                argument = getattr(other, 'argument')
                split = getattr(other, 'split')
                return (self.argument == argument and self.split == split)
            except AttributeError:
                pass
        return NotImplemented

    def __repr__(self) -> str:
        return f'ArgumentSpec({self.argument!r}, {self.split!r})'

    def validate(self) -> None:
        if not isinstance(self.argument, str):
            raise SpecValidationError(
                    f'ArgumentSpec argument must be a string. Got {type(self.argument)}')
        if not isinstance(self.split, bool):
            raise SpecValidationError(
                    f'ArgumentSpec split must be a boolean. Got {type(self.split)}')

    @classmethod
    def from_json(cls, data: Union[str, Dict[str, Any]]) -> "ArgumentSpec":
        """Convert a json-object (dict) to an ArgumentSpec."""
        if isinstance(data, str):
            return cls(data, split=True, origin=cls.OriginalType.STRING)
        if 'argument' not in data:
            raise SpecValidationError('ArgumentSpec must have an "argument" field')
        for k in data.keys():
            if k not in cls._fields:
                raise SpecValidationError(f'ArgumentSpec got an unknown field {k!r}')
        return cls(**data)

    @staticmethod
    def map_json(
        values: Optional["ArgumentList"]
    ) -> Optional[List[Union[str, Dict[str, Any]]]]:
        """Given a list of ArgumentSpec objects return a json-safe
        representation.of them."""
        if values is None:
            return None
        return [v.to_json() for v in values]

    @classmethod
    def from_general_args(cls, data: "GeneralArgList") -> "ArgumentList":
        """Convert a list of strs, dicts, or existing ArgumentSpec objects
        to a list of only ArgumentSpec objects.
        """
        out: ArgumentList = []
        for item in data:
            if isinstance(item, (str, dict)):
                out.append(cls.from_json(item))
            elif isinstance(item, cls):
                out.append(item)
            elif hasattr(item, 'to_json'):
                # This is a workaround for silly ceph mgr object/type identity
                # mismatches due to multiple python interpreters in use.
                # It should be safe because we already have to be able to
                # round-trip between json/yaml.
                out.append(cls.from_json(item.to_json()))
            else:
                raise SpecValidationError(f"Unknown type for argument: {type(item)}")
        return out


ArgumentList = List[ArgumentSpec]
GeneralArgList = List[Union[str, Dict[str, Any], "ArgumentSpec"]]


class ServiceSpec(object):
    """
    Details of service creation.

    Request to the orchestrator for a cluster of daemons
    such as MDS, RGW, iscsi gateway, nvmeof gateway, MONs, MGRs, Prometheus

    This structure is supposed to be enough information to
    start the services.
    """

    # list of all service type names that a ServiceSpec can be cast info
    KNOWN_SERVICE_TYPES = [
        'agent',
        'alertmanager',
        'ceph-exporter',
        'cephfs-mirror',
        'container',
        'crash',
        'elasticsearch',
        'grafana',
        'ingress',
        'mgmt-gateway',
        'oauth2-proxy',
        'iscsi',
        'jaeger-agent',
        'jaeger-collector',
        'jaeger-query',
        'jaeger-tracing',
        'loki',
        'mds',
        'mgr',
        'mon',
        'nfs',
        'node-exporter',
        'node-proxy',
        'nvmeof',
        'osd',
        'prometheus',
        'promtail',
        'pushgateway',
        'alloy',
        'rbd-mirror',
        'rgw',
        'rgw-gap-list',
        'smb',
        'snmp-gateway',
        'tso',
    ]

    # list of all service type names that require/get assigned a service_id value.
    # if a service is not listed here it *will not* be assigned a service_id even
    # if it is present in the JSON/YAML input
    REQUIRES_SERVICE_ID = [
        'container',
        'ingress',
        'iscsi',
        'mds',
        'nfs',
        'nvmeof',
        'rgw',
        'smb',
        'tso',
    ]

    # List of all services that can require TLS certifiactes
    REQUIRES_CERTIFICATES: Dict[str, RequiresCertificatesEntry] = {

        # Services that support user-provided certificates
        'rgw': {'user_cert_allowed': True, 'scope': 'service', 'requires_ca_cert': False},
        'ingress': {'user_cert_allowed': True, 'scope': 'service', 'requires_ca_cert': False},
        'iscsi': {'user_cert_allowed': True, 'scope': 'service', 'requires_ca_cert': False},
        'grafana': {'user_cert_allowed': True, 'scope': 'host', 'requires_ca_cert': False},
        'oauth2-proxy': {'user_cert_allowed': True, 'scope': 'host', 'requires_ca_cert': False},
        'mgmt-gateway': {'user_cert_allowed': True, 'scope': 'global', 'requires_ca_cert': False},
        'nvmeof': {'user_cert_allowed': True, 'scope': 'service', 'requires_ca_cert': False},
        'nfs': {'user_cert_allowed': True, 'scope': 'service', 'requires_ca_cert': True},
        'smb': {'user_cert_allowed': True, 'scope': 'service', 'requires_ca_cert': True},

        # Services that only support cephadm-signed certificates
        'agent': {'user_cert_allowed': False, 'scope': 'host', 'requires_ca_cert': False},
        'prometheus': {'user_cert_allowed': False, 'scope': 'host', 'requires_ca_cert': False},
        'alertmanager': {'user_cert_allowed': False, 'scope': 'host', 'requires_ca_cert': False},
        'ceph-exporter': {'user_cert_allowed': False, 'scope': 'host', 'requires_ca_cert': False},
        'node-exporter': {'user_cert_allowed': False, 'scope': 'host', 'requires_ca_cert': False},
        'pushgateway': {'user_cert_allowed': False, 'scope': 'host', 'requires_ca_cert': False},
        'node-proxy': {'user_cert_allowed': False, 'scope': 'host', 'requires_ca_cert': False},
        # 'loki'        : {'user_cert_allowed': False, 'scope': 'host'},
        # 'promtail'    : {'user_cert_allowed': False, 'scope': 'host'},
        # 'jaeger-agent': {'user_cert_allowed': False, 'scope': 'host'},
    }

    MANAGED_CONFIG_OPTIONS = [
        'mds_join_fs',
    ]

    @classmethod
    def _cls(cls: Type[ServiceSpecT], service_type: str) -> Type[ServiceSpecT]:
        from ceph.deployment.drive_group import DriveGroupSpec

        ret = {
            'mon': MONSpec,
            'rgw': RGWSpec,
            'nfs': NFSServiceSpec,
            'osd': DriveGroupSpec,
            'mds': MDSSpec,
            'iscsi': IscsiServiceSpec,
            'nvmeof': NvmeofServiceSpec,
            'alertmanager': AlertManagerSpec,
            'ingress': IngressSpec,
            'mgmt-gateway': MgmtGatewaySpec,
            'oauth2-proxy': OAuth2ProxySpec,
            'container': CustomContainerSpec,
            'grafana': GrafanaSpec,
            'node-exporter': MonitoringSpec,
            'ceph-exporter': CephExporterSpec,
            'prometheus': PrometheusSpec,
            'loki': MonitoringSpec,
            'promtail': MonitoringSpec,
            'alloy': MonitoringSpec,
            'pushgateway': MonitoringSpec,
            'rgw-gap-list': RGWGapListSpec,
            'snmp-gateway': SNMPGatewaySpec,
            'elasticsearch': TracingSpec,
            'jaeger-agent': TracingSpec,
            'jaeger-collector': TracingSpec,
            'jaeger-query': TracingSpec,
            'jaeger-tracing': TracingSpec,
            'node-proxy': NodeProxySpec,
            'agent': AgentSpec,
            SMBSpec.service_type: SMBSpec,
            'tso': TSOSpec,
        }.get(service_type, cls)
        if ret == ServiceSpec and not service_type:
            raise SpecValidationError('Spec needs a "service_type" key.')
        return ret

    def __new__(cls: Type[ServiceSpecT], *args: Any, **kwargs: Any) -> ServiceSpecT:
        """
        Some Python foo to make sure, we don't have an object
        like `ServiceSpec('rgw')` of type `ServiceSpec`. Now we have:

        >>> type(ServiceSpec('rgw')) == type(RGWSpec('rgw'))
        True

        """
        if cls != ServiceSpec:
            return object.__new__(cls)
        service_type = kwargs.get('service_type', args[0] if args else None)
        sub_cls: Any = cls._cls(service_type)
        return object.__new__(sub_cls)

    def __getnewargs__(self) -> tuple[str]:
        """
        Pickle will pass the return of this function to __new__ upon
        unpickle.  We need to ensure it gets service_type in order
        to get the right subtype.
        """
        return (self.service_type,)

    def __init__(self,
                 service_type: str,
                 service_id: Optional[str] = None,
                 placement: Optional[PlacementSpec] = None,
                 count: Optional[int] = None,
                 config: Optional[Dict[str, str]] = None,
                 ssl: Optional[bool] = False,
                 certificate_source: Optional[str] = None,
                 custom_sans: Optional[List[str]] = None,
                 ssl_cert: Optional[str] = None,
                 ssl_key: Optional[str] = None,
                 unmanaged: bool = False,
                 preview_only: bool = False,
                 networks: Optional[List[str]] = None,
                 targets: Optional[List[str]] = None,
                 remote_write_url: Optional[str] = None,
                 remote_write_allowed_metrics: Optional[str] = None,
                 extra_container_args: Optional[GeneralArgList] = None,
                 extra_entrypoint_args: Optional[GeneralArgList] = None,
                 custom_configs: Optional[List[CustomConfig]] = None,
                 ip_addrs: Optional[Dict[str, str]] = None,
                 ssl_ca_cert: Optional[str] = None,
                 termination_grace_period_seconds: Optional[int] = None,
                 ):

        #: See :ref:`orchestrator-cli-placement-spec`.
        self.placement = PlacementSpec() if placement is None else placement  # type: PlacementSpec

        assert service_type in ServiceSpec.KNOWN_SERVICE_TYPES, service_type
        #: The type of the service. Needs to be either a Ceph
        #: service (``mon``, ``crash``, ``mds``, ``mgr``, ``osd`` or
        #: ``rbd-mirror``), a gateway (``nfs`` or ``rgw``), part of the
        #: monitoring stack (``alertmanager``, ``grafana``, ``node-exporter`` or
        #: ``prometheus``) or (``container``) for custom containers.
        self.service_type = service_type

        #: The name of the service. Required for ``iscsi``, ``nvmeof``, ``mds``, ``nfs``, ``osd``,
        #: ``rgw``, ``container``, ``ingress``
        self.service_id = None

        if self.service_type in self.REQUIRES_CERTIFICATES:
            self.certificate_source = certificate_source
            self.ssl = ssl
            self.ssl_cert = ssl_cert
            self.ssl_key = ssl_key
            self.ssl_ca_cert = ssl_ca_cert
            self.custom_sans = custom_sans

        if self.service_type in self.REQUIRES_SERVICE_ID or self.service_type == 'osd':
            self.service_id = service_id

        #: If set to ``true``, the orchestrator will not deploy nor remove
        #: any daemon associated with this service. Placement and all other properties
        #: will be ignored. This is useful, if you do not want this service to be
        #: managed temporarily. For cephadm, See :ref:`cephadm-spec-unmanaged`
        self.unmanaged = unmanaged
        self.preview_only = preview_only

        #: A list of network identities instructing the daemons to only bind
        #: on the particular networks in that list. In case the cluster is distributed
        #: across multiple networks, you can add multiple networks. See
        #: :ref:`cephadm-monitoring-networks-ports`,
        #: :ref:`cephadm-rgw-networks` and :ref:`cephadm-mgr-networks`.
        self.networks: List[str] = networks or []
        self.targets: List[str] = targets or []
        self.remote_write_url = remote_write_url
        self.remote_write_allowed_metrics = remote_write_allowed_metrics

        self.config: Optional[Dict[str, str]] = None
        if config:
            self.config = {k.replace(' ', '_'): v for k, v in config.items()}

        self.extra_container_args: Optional[ArgumentList] = None
        self.extra_entrypoint_args: Optional[ArgumentList] = None
        if extra_container_args:
            self.extra_container_args = ArgumentSpec.from_general_args(
                extra_container_args)
        if extra_entrypoint_args:
            self.extra_entrypoint_args = ArgumentSpec.from_general_args(
                extra_entrypoint_args)
        self.custom_configs: Optional[List[CustomConfig]] = custom_configs

        # ip_addrs is a dict where each key is a hostname and the corresponding value
        # is the IP address {hostname: ip} that the NFS service should bind to on that host.
        self.ip_addrs = ip_addrs

        self.termination_grace_period_seconds = termination_grace_period_seconds
        if (
            self.termination_grace_period_seconds is not None
            and self.termination_grace_period_seconds < 0
        ):
            raise SpecValidationError(
                'termination_grace_period_seconds must be >= 0'
            )

    def __setattr__(self, name: str, value: Any) -> None:
        if value is not None and name in ('extra_container_args', 'extra_entrypoint_args'):
            for v in value:
                tname = str(type(v))
                if 'ArgumentSpec' not in tname:
                    raise TypeError(
                        f"{name} is not all ArgumentSpec values:"
                        f" {v!r}(is {type(v)} in {value!r}")

        super().__setattr__(name, value)

    @classmethod
    @handle_type_error
    def from_json(cls: Type[ServiceSpecT], json_spec: Dict) -> ServiceSpecT:
        """
        Initialize 'ServiceSpec' object data from a json structure

        There are two valid styles for service specs:

        the "old" style:

        .. code:: yaml

            service_type: nfs
            service_id: foo
            pool: mypool
            namespace: myns

        and the "new" style:

        .. code:: yaml

            service_type: nfs
            service_id: foo
            config:
              some_option: the_value
            networks: [10.10.0.0/16]
            spec:
              pool: mypool
              namespace: myns

        In https://tracker.ceph.com/issues/45321 we decided that we'd like to
        prefer the new style as it is more readable and provides a better
        understanding of what fields are special for a give service type.

        Note, we'll need to stay compatible with both versions for the
        the next two major releases (octopus, pacific).

        :param json_spec: A valid dict with ServiceSpec

        :meta private:
        """
        if not isinstance(json_spec, dict):
            raise SpecValidationError(
                f'Service Spec is not an (JSON or YAML) object. got "{str(json_spec)}"')

        json_spec = cls.normalize_json(json_spec)

        c = json_spec.copy()

        # kludge to make `from_json` compatible to `Orchestrator.describe_service`
        # Open question: Remove `service_id` form to_json?
        if c.get('service_name', ''):
            service_type_id = c['service_name'].split('.', 1)

            if not c.get('service_type', ''):
                c['service_type'] = service_type_id[0]
            if not c.get('service_id', '') and len(service_type_id) > 1:
                c['service_id'] = service_type_id[1]
            del c['service_name']

        service_type = c.get('service_type', '')
        _cls = cls._cls(service_type)

        if 'status' in c:
            del c['status']  # kludge to make us compatible to `ServiceDescription.to_json()`

        return _cls._from_json_impl(c)  # type: ignore

    @staticmethod
    def normalize_json(json_spec: dict) -> dict:
        networks = json_spec.get('networks')
        if networks is None:
            return json_spec
        if isinstance(networks, list):
            return json_spec
        if not isinstance(networks, str):
            raise SpecValidationError(f'Networks ({networks}) must be a string or list of strings')
        json_spec['networks'] = [networks]
        return json_spec

    @classmethod
    def _from_json_impl(cls: Type[ServiceSpecT], json_spec: dict) -> ServiceSpecT:
        args = {}  # type: Dict[str, Any]
        for k, v in json_spec.items():
            if k == 'placement':
                v = PlacementSpec.from_json(v)
            if k == 'custom_configs':
                v = [CustomConfig.from_json(c) for c in v]
            if k == 'spec':
                args.update(v)
                continue
            args.update({k: v})
        _cls = cls(**args)
        if _service_spec_from_json_validate:
            _cls.validate()
        return _cls

    def service_name(self) -> str:
        n = self.service_type
        if self.service_id:
            n += '.' + self.service_id
        return n

    def get_port_start(self) -> List[int]:
        # If defined, we will allocate and number ports starting at this
        # point.
        return []

    def get_virtual_ip(self) -> Optional[str]:
        return None

    def is_using_certificates_source(self, source: CertificateSource) -> bool:
        return getattr(self, 'ssl', False) is True and self.certificate_source == source.value

    def to_json(self):
        # type: () -> OrderedDict[str, Any]
        ret: OrderedDict[str, Any] = OrderedDict()
        ret['service_type'] = self.service_type
        if self.service_id:
            ret['service_id'] = self.service_id
        ret['service_name'] = self.service_name()
        if self.placement.to_json():
            ret['placement'] = self.placement.to_json()
        if self.unmanaged:
            ret['unmanaged'] = self.unmanaged
        if self.networks:
            ret['networks'] = self.networks
        if self.extra_container_args:
            ret['extra_container_args'] = ArgumentSpec.map_json(
                self.extra_container_args
            )
        if self.extra_entrypoint_args:
            ret['extra_entrypoint_args'] = ArgumentSpec.map_json(
                self.extra_entrypoint_args
            )
        if self.custom_configs:
            ret['custom_configs'] = [c.to_json() for c in self.custom_configs]

        c = {}
        for key, val in sorted(self.__dict__.items(), key=lambda tpl: tpl[0]):
            if key in ret:
                continue
            if hasattr(val, 'to_json'):
                val = val.to_json()
            if val:
                c[key] = val

        if getattr(self, 'termination_grace_period_seconds', None) is not None:
            c['termination_grace_period_seconds'] = self.termination_grace_period_seconds

        if self.service_type in self.REQUIRES_CERTIFICATES:

            tls: TLSBlock = {}
            if self.ssl:
                tls['ssl'] = self.ssl
            if self.certificate_source:
                tls['certificate_source'] = self.certificate_source
            if self.ssl_cert and self.certificate_source == CertificateSource.INLINE.value:
                tls['ssl_cert'] = self.ssl_cert
            if self.ssl_key and self.certificate_source == CertificateSource.INLINE.value:
                tls['ssl_key'] = self.ssl_key
            if self.custom_sans:
                tls['custom_sans'] = self.custom_sans
            c.update(tls)

        if c:
            ret['spec'] = c
        return ret

    def _normalize_and_validate_tls(self) -> None:

        # If service has an 'ssl' toggle and it's off, ignore TLS-related fields.
        if not self.ssl:
            return

        valid_sources = {e.value for e in CertificateSource}
        if self.certificate_source and self.certificate_source not in valid_sources:
            raise SpecValidationError(
                f"Invalid certificate_source: '{self.certificate_source}'. "
                f"Valid values are: {', '.join(sorted(valid_sources))}"
            )

        has_cert = bool(getattr(self, "ssl_cert", None))
        has_key = bool(getattr(self, "ssl_key", None))
        has_ca_cert = bool(getattr(self, "ssl_ca_cert", None))
        has_cert_src = bool(getattr(self, "certificate_source", None))

        # Pairing rule for legacy inline specs
        if (has_cert or has_key) and not (has_cert and has_key):
            raise SpecValidationError(
                "Inline TLS credentials detected but incomplete: "
                "both ssl_cert and ssl_key must be provided."
            )

        # Back-compat inference: old specs implied INLINE if cert+key were embedded
        if not has_cert_src:
            if has_cert and has_key:
                self.certificate_source = CertificateSource.INLINE.value
            else:
                # set the default source to cephadm-signed
                self.certificate_source = CertificateSource.CEPHADM_SIGNED.value

        # Per-source constraints
        if self.certificate_source == CertificateSource.INLINE.value:
            if not (has_cert and has_key):
                raise SpecValidationError(
                    f"When using '{CertificateSource.INLINE.value}' certificate_source, "
                    "both an embedded certificate (ssl_cert) and private key"
                    "(ssl_key) must be provided."
                )
            if (
                self.REQUIRES_CERTIFICATES[self.service_type].get('requires_ca_cert', False)
                and not has_ca_cert
            ):
                raise SpecValidationError(
                    f'CA certificate required for {self.service_type} service'
                )
        if (
            self.certificate_source == CertificateSource.CEPHADM_SIGNED.value
            and (has_cert or has_key)
        ):
            raise SpecValidationError(
                f"When using certificate_source '{self.certificate_source}', custom "
                "ssl_cert or ssl_key must not be provided."
            )

    def validate(self) -> None:
        if not self.service_type:
            raise SpecValidationError('Cannot add Service: type required')

        if self.service_type in self.REQUIRES_CERTIFICATES:
            self._normalize_and_validate_tls()

        if self.service_type != 'osd':
            if self.service_type in self.REQUIRES_SERVICE_ID and not self.service_id:
                raise SpecValidationError('Cannot add Service: id required')
            if self.service_type not in self.REQUIRES_SERVICE_ID and self.service_id:
                raise SpecValidationError(
                        f'Service of type \'{self.service_type}\' should not contain a service id')

        if self.service_id:
            if not re.match('^[a-zA-Z0-9_.-]+$', str(self.service_id)):
                raise SpecValidationError('Service id contains invalid characters, '
                                          'only [a-zA-Z0-9_.-] allowed')

        if self.placement is not None:
            self.placement.validate()
        if self.config:
            for k, v in self.config.items():
                if k in self.MANAGED_CONFIG_OPTIONS:
                    raise SpecValidationError(
                        f'Cannot set config option {k} in spec: it is managed by cephadm'
                    )
        for network in self.networks or []:
            try:
                ip_network(network)
            except ValueError as e:
                raise SpecValidationError(
                    f'Cannot parse network {network}: {e}'
                )

    def __repr__(self) -> str:
        y = yaml.dump(cast(dict, self), default_flow_style=False)
        return f"{self.__class__.__name__}.from_json(yaml.safe_load('''{y}'''))"

    def __eq__(self, other: Any) -> bool:
        return (self.__class__ == other.__class__
                and
                self.__dict__ == other.__dict__)

    def one_line_str(self) -> str:
        return '<{} for service_name={}>'.format(self.__class__.__name__, self.service_name())

    @staticmethod
    def yaml_representer(dumper: 'yaml.SafeDumper', data: 'ServiceSpec') -> Any:
        json_data = data.to_json()
        spec = json_data.get('spec', {})

        # Marking multi-line strings with the YamlLiteralString class
        for key, value in spec.items():
            if isinstance(value, str) and '\n' in value:
                spec[key] = YamlLiteralString(value)

        return dumper.represent_dict(cast(Mapping, json_data.items()))


yaml.add_representer(ServiceSpec, ServiceSpec.yaml_representer)


class NFSServiceSpec(ServiceSpec):
    COLOCATION_PORT_FIELDS = ['data_port', 'monitoring_port', 'cluster_qos_port']
    COLOCATION_PORT_FIELDS_WITH_RDMA = [
        'data_port',
        'monitoring_port',
        'cluster_qos_port',
        'rdma_port'
    ]
    MAX_CLIENTS_PER_POOL = 64

    def __init__(self,
                 service_type: str = 'nfs',
                 service_id: Optional[str] = None,
                 placement: Optional[PlacementSpec] = None,
                 unmanaged: bool = False,
                 preview_only: bool = False,
                 config: Optional[Dict[str, str]] = None,
                 networks: Optional[List[str]] = None,
                 ip_addrs: Optional[Dict[str, str]] = None,
                 port: Optional[int] = None,
                 monitoring_networks: Optional[List[str]] = None,
                 monitoring_ip_addrs: Optional[Dict[str, str]] = None,
                 monitoring_port: Optional[int] = None,
                 virtual_ip: Optional[str] = None,
                 enable_nlm: bool = False,
                 enable_haproxy_protocol: bool = False,
                 enable_rdma: bool = False,
                 rdma_port: Optional[int] = None,
                 extra_container_args: Optional[GeneralArgList] = None,
                 extra_entrypoint_args: Optional[GeneralArgList] = None,
                 idmap_conf: Optional[Dict[str, Dict[str, str]]] = None,
                 custom_configs: Optional[List[CustomConfig]] = None,
                 cluster_qos_config: Optional[Dict[str, Union[str, bool, int]]] = None,
                 cluster_qos_port: Optional[int] = None,
                 kmip_cert: Optional[str] = None,
                 kmip_key: Optional[str] = None,
                 kmip_ca_cert: Optional[str] = None,
                 kmip_host_list: Optional[List[Union[str, Dict[str, Union[str, int]]]]] = None,
                 ssl: bool = False,
                 ssl_cert: Optional[str] = None,
                 ssl_key: Optional[str] = None,
                 ssl_ca_cert: Optional[str] = None,
                 certificate_source: Optional[str] = None,
                 custom_sans: Optional[List[str]] = None,
                 tls_ktls: bool = False,
                 tls_debug: bool = False,
                 tls_min_version: Optional[str] = None,
                 tls_ciphers: Optional[str] = None,
                 colocation_ports: Optional[List[Dict[str, int]]] = None,
                 enable_nfsv3: bool = False,
                 enable_nfs_metrics: bool = False,
                 enable_client_object_cache: bool = False,
                 client_object_cache_size: Optional[Union[str, int]] = None,
                 client_object_cache_max_dirty: Optional[Union[str, int]] = None,
                 enable_cephfs_client_log: bool = False,
                 objecter_dispatch_to_session_strand: bool = True,
                 cephfs_client_log_level: Optional[int] = None,
                 cephfs_client_log_dir: Optional[str] = None,
                 mem_stats_disable: bool = False,
                 clients_per_pool: Optional[int] = None,
                 log_to_file: bool = False,
                 ):
        assert service_type == 'nfs'
        super(NFSServiceSpec, self).__init__(
            'nfs', service_id=service_id,
            placement=placement, unmanaged=unmanaged, preview_only=preview_only,
            config=config, networks=networks, extra_container_args=extra_container_args,
            extra_entrypoint_args=extra_entrypoint_args, custom_configs=custom_configs,
            ip_addrs=ip_addrs, ssl=ssl, ssl_cert=ssl_cert, ssl_key=ssl_key, ssl_ca_cert=ssl_ca_cert,
            certificate_source=certificate_source, custom_sans=custom_sans)

        self.port = port

        # monitoring_ip_addrs is a dictionary where each key is a hostname and the corresponding
        # value is the IP address {hostname: ip} that the monitor should bind to on that host.
        # monitoring_networks is a list of networks where the monitor is allowed to bind.
        # user can pass one parameter to bind monitor on specific IP.
        self.monitoring_ip_addrs = monitoring_ip_addrs
        self.monitoring_networks = monitoring_networks
        self.monitoring_port = monitoring_port

        self.virtual_ip = virtual_ip
        self.enable_haproxy_protocol = enable_haproxy_protocol
        self.idmap_conf = idmap_conf
        self.enable_nlm = enable_nlm
        self.enable_rdma = enable_rdma
        self.rdma_port = rdma_port
        self.cluster_qos_config = cluster_qos_config
        self.cluster_qos_port = cluster_qos_port
        self.enable_nfsv3 = enable_nfsv3
        self.enable_nfs_metrics = enable_nfs_metrics

        # Ceph client object cache settings written to ganesha.conf CEPH block.
        # Disabled by default; enabling it increases Ganesha memory use.
        # Size fields accept int bytes or strings like "512KiB", "100MB", "1GiB".
        self.enable_client_object_cache = enable_client_object_cache
        self.client_object_cache_size = client_object_cache_size
        self.client_object_cache_max_dirty = client_object_cache_max_dirty

        self.enable_cephfs_client_log = enable_cephfs_client_log
        self.objecter_dispatch_to_session_strand = objecter_dispatch_to_session_strand
        self.cephfs_client_log_level = cephfs_client_log_level
        self.cephfs_client_log_dir = cephfs_client_log_dir
        # Disables per-component memory-statistics capture in NFS_CORE_PARAM.
        # Applied at daemon startup only; requires daemon restart to take effect.
        self.mem_stats_disable = mem_stats_disable
        # When True, NFS-Ganesha writes server logs to a file instead of STDERR.
        self.log_to_file = log_to_file

        # Max independent CephFS client handles Ganesha may use per filesystem.
        self.clients_per_pool = clients_per_pool

        # colocation_ports is a list of port dicts for ADDITIONAL colocated daemons
        # The first daemon always uses port and monitoring_port from the spec
        # Format: [{'data_port': 1234, 'monitoring_port': 5678}, ...]
        self.colocation_ports = colocation_ports

        self.kmip_cert = kmip_cert
        self.kmip_key = kmip_key
        self.kmip_ca_cert = kmip_ca_cert
        self.kmip_host_list: list[Dict[str, Union[str, int]]] = []
        if kmip_host_list is not None:
            if not isinstance(kmip_host_list, list):
                raise SpecValidationError(
                    f'kmip_host_list must be a list, got: {kmip_host_list}.'
                )
            for host_obj in kmip_host_list:
                if isinstance(host_obj, str):
                    self.kmip_host_list.append({'addr': host_obj})
                elif isinstance(host_obj, dict):
                    self.kmip_host_list.append(host_obj)
                else:
                    raise SpecValidationError(
                        f'kmip_host_list contains an invalid element: {host_obj}.'
                    )
        # TLS fields
        self.tls_ciphers = tls_ciphers
        self.tls_ktls = tls_ktls
        self.tls_debug = tls_debug
        self.tls_min_version = tls_min_version

    def get_colocation_port_fields(self) -> List[str]:
        """Return port fields for colocation; include rdma_port when RDMA is enabled."""
        if self.enable_rdma:
            return self.COLOCATION_PORT_FIELDS_WITH_RDMA
        return self.COLOCATION_PORT_FIELDS

    def get_port_start(self) -> List[int]:
        ports = [self.port or 2049, self.monitoring_port or 9587, self.cluster_qos_port or 31311]
        if self.enable_rdma:
            ports.append(self.rdma_port or 20049)
        return ports

    def get_colocation_ports_list(self) -> List[List[int]]:
        """
        Convert the colocation_ports dictionary into a list of port lists
        so the scheduler can handle port assignment in a generic way
        """
        if not self.colocation_ports:
            return []
        fields = self.get_colocation_port_fields()
        return [[port_dict[field] for field in fields]
                for port_dict in self.colocation_ports]

    def rados_config_name(self):
        # type: () -> str
        return 'conf-' + self.service_name()

    def validate_colocation_ports(self) -> None:
        """Validate colocation_ports configuration."""
        if not self.colocation_ports:
            return
        # Validate entry count matches placement requirements
        if self.placement:
            actual = len(self.colocation_ports)
            if self.placement.count_per_host:
                expected = self.placement.count_per_host - 1
                if actual < expected:
                    raise SpecValidationError(
                        f"colocation_ports requires {expected} entries for "
                        f"count_per_host={self.placement.count_per_host} (got {actual}). First "
                        "daemon uses base ports, remaining need custom ports."
                    )
            elif self.placement.count:
                expected = self.placement.count - 1
                if actual < expected:
                    raise SpecValidationError(
                        f"colocation_ports requires {expected} entries for "
                        f"count={self.placement.count} (got {actual}). First daemon uses base "
                        "ports, remaining need custom ports."
                    )
        # Validate that each entry has the required port fields
        fields = self.get_colocation_port_fields()
        for idx, port_dict in enumerate(self.colocation_ports):
            if not isinstance(port_dict, dict):
                raise SpecValidationError(
                    f"colocation_ports[{idx}] must be a dict with "
                    f"fields: {', '.join(fields)}"
                )
            missing = [f for f in fields if f not in port_dict]
            if missing:
                missing_str = ', '.join(missing)
                format_str = ', '.join(f'{f!r}: <port>' for f in fields)
                raise SpecValidationError(
                    f"Invalid NFS spec: colocation_ports[{idx}] missing required "
                    f"fields: {missing_str}. Expected format: {{{format_str}}}"
                )

    def validate(self) -> None:
        super(NFSServiceSpec, self).validate()

        if self.placement is not None and self.placement.count_per_host is not None:
            raise SpecValidationError(
                "Placement 'count_per_host' is not supported for nfs service."
            )

        if self.virtual_ip and (self.ip_addrs or self.networks):
            raise SpecValidationError("Invalid NFS spec: Cannot set virtual_ip and "
                                      f"{'ip_addrs' if self.ip_addrs else 'networks'} fields")
        kmip_field_names = [
            'kmip_cert',
            'kmip_key',
            'kmip_ca_cert',
            'kmip_host_list'
        ]
        kmip_fields = [getattr(self, kmip_field) for kmip_field in kmip_field_names]
        if any(kmip_fields) and not all(kmip_fields):
            raise SpecValidationError(
                f'Either none or all of {kmip_field_names} attributes must be set'
            )
        for kmip_host in self.kmip_host_list:
            if 'addr' not in kmip_host:
                raise SpecValidationError(
                    "Each dictionary in kmip_host_list must include the 'addr' key."
                    f"{kmip_host} is missing 'addr'."
                )
            if 'port' in kmip_host:
                port = kmip_host['port']
                # bool is a subclass of int, so reject it explicitly
                if isinstance(port, bool) or not isinstance(port, int):
                    raise SpecValidationError(
                        f'Provided port is not valid for {kmip_host} in kmip_host_list.'
                    )
                validate_port(port, f'port for {kmip_host} in kmip_host_list')

        verify_boolean(self.enable_client_object_cache, "enable_client_object_cache")
        verify_boolean(self.mem_stats_disable, "mem_stats_disable")
        if self.clients_per_pool is not None:
            verify_int(self.clients_per_pool, "clients_per_pool")
            if not 2 <= self.clients_per_pool <= self.MAX_CLIENTS_PER_POOL:
                raise SpecValidationError(
                    "Invalid NFS spec: clients_per_pool must be an integer between 2 "
                    f"and {self.MAX_CLIENTS_PER_POOL} (NFS-Ganesha rejects a larger "
                    "pool). Once an NFS cluster uses a pool this field can only "
                    "be raised."
                )
        cache_size = verify_size_with_units(
            self.client_object_cache_size, "client_object_cache_size"
        )
        cache_max_dirty = verify_size_with_units(
            self.client_object_cache_max_dirty, "client_object_cache_max_dirty"
        )
        if (
            cache_size is not None
            and cache_max_dirty is not None
            and cache_size <= cache_max_dirty
        ):
            raise SpecValidationError(
                "Invalid NFS spec: client_object_cache_size must be greater than "
                "client_object_cache_max_dirty"
            )

        # Validate colocation_ports
        self.validate_colocation_ports()

        # validate qos dict
        if self.cluster_qos_config:
            qos_enable = self.cluster_qos_config.get('enable_qos', True)
            enable_bw_ctrl = self.cluster_qos_config.get('enable_bw_control', False)
            combined_bw_ctrl = self.cluster_qos_config.get('combined_rw_bw_control', False)
            enable_ops_ctrl = self.cluster_qos_config.get('enable_iops_control', False)
            for key in [qos_enable, enable_bw_ctrl, combined_bw_ctrl, enable_ops_ctrl]:
                if not isinstance(key, bool):
                    raise SpecValidationError('Invalid NFS spec: cluster_qos_config is not correct')
            if not qos_enable or not (enable_bw_ctrl or enable_ops_ctrl):
                # this means bandwidth or iops qos won't be enable, we don't need to set qos
                self.cluster_qos_config = None
                return

            # Verify qos_type
            qos_type = self.cluster_qos_config.get('qos_type')
            valid_qos_types = ['PerShare', 'PerClient', 'PerShare_PerClient']
            if not qos_type:
                raise SpecValidationError(
                    'Invalid NFS spec: to set cluster-level QoS, "qos_type" must be provided.'
                )
            if qos_type not in valid_qos_types:
                raise SpecValidationError(
                    f'Invalid NFS spec: "{qos_type}" is not a valid qos_type. '
                    f'Valid types are: {"|".join(valid_qos_types)}.'
                )

            # Verify bandwidth and IOPS types
            for key, value in self.cluster_qos_config.items():
                if key.endswith('bw') and not isinstance(value, str):
                    raise SpecValidationError(
                        f"Invalid NFS spec: bandwidth '{key}' should be a string"
                    )
                if key.endswith('iops') and not isinstance(value, int):
                    raise SpecValidationError(
                        f"Invalid NFS spec: IOPS '{key}' should be an integer")

        if self.enable_cephfs_client_log:
            if self.cephfs_client_log_level is not None:
                verify_non_negative_int(
                    self.cephfs_client_log_level, "cephfs_client_log_level")
            verify_dir_path(self.cephfs_client_log_dir, "cephfs_client_log_dir")

        # TLS certificate validation
        if self.ssl and not self.certificate_source:
            raise SpecValidationError('If SSL is enabled, a certificate source must be provided.')
        if self.certificate_source == CertificateSource.INLINE.value:
            tls_field_names = [
                'ssl_cert',
                'ssl_key',
                'ssl_ca_cert',
            ]
            tls_fields = [getattr(self, tls_field) for tls_field in tls_field_names]
            if any(tls_fields) and not all(tls_fields):
                raise SpecValidationError(
                    f'Either none or all of {tls_field_names} attributes must be set'
                )


yaml.add_representer(NFSServiceSpec, ServiceSpec.yaml_representer)


class RGWSpec(ServiceSpec):
    """
    Settings to configure a (multisite) Ceph RGW

    .. code-block:: yaml

        service_type: rgw
        service_id: myrealm.myzone
        spec:
            rgw_realm: myrealm
            rgw_zonegroup: myzonegroup
            rgw_zone: myzone
            ssl: true
            rgw_frontend_port: 1234
            rgw_frontend_http_port: 4321
            rgw_frontend_type: beast
            rgw_frontend_ssl_certificate: ...
            # Optional: enable D3N (L1 datacache) for RGW
            d3n_cache:
                filesystem: xfs          # default: xfs
                size: 10G                # required; int bytes or string with K/M/G/T/P
                devices:                 # required; per-host list of devices
                    host1:
                      - /dev/nvme0n1
                    host2:
                      - /dev/nvme1n1
                      - /dev/nvme2n1

    See also: :ref:`orchestrator-cli-service-spec`
    """

    MANAGED_CONFIG_OPTIONS = ServiceSpec.MANAGED_CONFIG_OPTIONS + [
        'rgw_zone',
        'rgw_realm',
        'rgw_zonegroup',
        'rgw_frontends',
    ]

    def __init__(self,
                 service_type: str = 'rgw',
                 service_id: Optional[str] = None,
                 placement: Optional[PlacementSpec] = None,
                 rgw_realm: Optional[str] = None,
                 rgw_zonegroup: Optional[str] = None,
                 rgw_zone: Optional[str] = None,
                 rgw_frontend_port: Optional[int] = None,
                 rgw_frontend_http_port: Optional[int] = None,
                 rgw_frontend_ssl_certificate: Optional[Union[str, List[str]]] = None,
                 rgw_frontend_type: Optional[str] = None,
                 rgw_frontend_extra_args: Optional[List[str]] = None,
                 unmanaged: bool = False,
                 ssl: bool = False,
                 certificate_source: Optional[str] = None,
                 ssl_cert: Optional[str] = None,
                 ssl_key: Optional[str] = None,
                 custom_sans: Optional[List[str]] = None,
                 preview_only: bool = False,
                 config: Optional[Dict[str, str]] = None,
                 networks: Optional[List[str]] = None,
                 subcluster: Optional[str] = None,  # legacy, only for from_json on upgrade
                 extra_container_args: Optional[GeneralArgList] = None,
                 extra_entrypoint_args: Optional[GeneralArgList] = None,
                 custom_configs: Optional[List[CustomConfig]] = None,
                 only_bind_port_on_networks: bool = False,
                 rgw_realm_token: Optional[str] = None,
                 update_endpoints: Optional[bool] = False,
                 zone_endpoints: Optional[str] = None,  # comma separated endpoints list
                 zonegroup_hostnames: Optional[List[str]] = None,
                 data_pool_attributes: Optional[Dict[str, str]] = None,
                 rgw_user_counters_cache: Optional[bool] = False,
                 rgw_user_counters_cache_size: Optional[int] = None,
                 rgw_bucket_counters_cache: Optional[bool] = False,
                 rgw_bucket_counters_cache_size: Optional[int] = None,
                 generate_cert: bool = False,
                 disable_multisite_sync_traffic: Optional[bool] = None,
                 wildcard_enabled: Optional[bool] = False,
                 rgw_exit_timeout_secs: int = 120,
                 qat: Optional[Dict[str, str]] = None,
                 d3n_cache: Optional[Dict[str, Any]] = None,
                 metrics_push_enabled: Optional[bool] = None,
                 metrics_push_interval: Optional[int] = None,
                 metrics_push_timeout: Optional[int] = None,
                 ):
        assert service_type == 'rgw', service_type

        # for backward compatibility with octopus spec files,
        if not service_id and (rgw_realm and rgw_zone):
            service_id = rgw_realm + '.' + rgw_zone

        super(RGWSpec, self).__init__(
            'rgw', service_id=service_id,
            ssl=ssl,
            certificate_source=certificate_source,
            ssl_cert=ssl_cert,
            ssl_key=ssl_key,
            custom_sans=custom_sans,
            placement=placement, unmanaged=unmanaged,
            preview_only=preview_only, config=config, networks=networks,
            extra_container_args=extra_container_args, extra_entrypoint_args=extra_entrypoint_args,
            custom_configs=custom_configs)

        #: The RGW realm associated with this service. Needs to be manually created
        #: if the spec is being applied directly to cephdam. In case of rgw module
        #: the realm is created automatically.
        self.rgw_realm: Optional[str] = rgw_realm
        #: The RGW zonegroup associated with this service. Needs to be manually created
        #: if the spec is being applied directly to cephdam. In case of rgw module
        #: the zonegroup is created automatically.
        self.rgw_zonegroup: Optional[str] = rgw_zonegroup
        #: The RGW zone associated with this service. Needs to be manually created
        #: if the spec is being applied directly to cephdam. In case of rgw module
        #: the zone is created automatically.
        self.rgw_zone: Optional[str] = rgw_zone
        #: Port of the RGW daemons
        self.rgw_frontend_port: Optional[int] = rgw_frontend_port
        #: Secondary RGW frontend port, intended for HTTP (unencrypted) traffic only.
        self.rgw_frontend_http_port: Optional[int] = rgw_frontend_http_port
        #: List of SSL certificates
        self.rgw_frontend_ssl_certificate: Optional[Union[str, List[str]]] \
            = rgw_frontend_ssl_certificate
        #: civetweb or beast (default: beast). See :ref:`rgw_frontends`
        self.rgw_frontend_type: Optional[str] = rgw_frontend_type
        #: List of extra arguments for rgw_frontend in the form opt=value. See :ref:`rgw_frontends`
        self.rgw_frontend_extra_args: Optional[List[str]] = rgw_frontend_extra_args
        #: enable SSL
        self.ssl = ssl
        self.rgw_realm_token = rgw_realm_token
        self.update_endpoints = update_endpoints
        self.zone_endpoints = zone_endpoints
        self.zonegroup_hostnames = zonegroup_hostnames
        #: Whether to limit ip we bind to to what's specified in "networks" parameter
        self.only_bind_port_on_networks = only_bind_port_on_networks

        #: To track op metrics by user config value rgw_user_counters_cache must be set to true
        self.rgw_user_counters_cache = rgw_user_counters_cache
        #: Used to set number of entries in each cache of user counters
        self.rgw_user_counters_cache_size = rgw_user_counters_cache_size
        #: To track op metrics by bucket config value rgw_bucket_counters_cache must be set to true
        self.rgw_bucket_counters_cache = rgw_bucket_counters_cache
        #: Used to set number of entries in each cache of bucket counters
        self.rgw_bucket_counters_cache_size = rgw_bucket_counters_cache_size
        #: Whether we should generate a cert/key for the user if not provided
        self.generate_cert = generate_cert
        #: Used to make RGW not do multisite replication so it can dedicate to IO
        self.disable_multisite_sync_traffic = disable_multisite_sync_traffic
        self.wildcard_enabled = wildcard_enabled
        #: Attributes for <zone-name>.rgw.buckets.data pool created in rgw realm bootstrap command
        self.data_pool_attributes = data_pool_attributes
        #: How long the RGW will wait to try and complete client requests when told to shut down
        self.rgw_exit_timeout_secs = rgw_exit_timeout_secs

        self.qat = qat or {}
        self.d3n_cache = d3n_cache or {}

        # Enable periodic push of per-bucket/per-user usage metrics to pushgateway
        self.metrics_push_enabled = metrics_push_enabled
        # How often (in seconds) the metrics push job runs (default: 3600 = 1 hour)
        self.metrics_push_interval = metrics_push_interval
        # Max time (in seconds) the job can run before being killed (default: 300)
        self.metrics_push_timeout = metrics_push_timeout

    def get_port_start(self) -> List[int]:
        ports = self.get_port()
        return ports

    def get_http_port(self) -> Optional[int]:
        """Secondary (plain HTTP) port. Only honoured when SSL is enabled."""
        if self.ssl and self.rgw_frontend_http_port:
            return self.rgw_frontend_http_port
        return None

    def get_port(self) -> List[int]:
        # Layout: [primary, HTTP port (only if set), extra ssl_port (only if set)].
        # With SSL enabled the primary port is always present (defaulting to
        # 443) as soon as another port is declared, either through
        # rgw_frontend_http_port or an "ssl_port=" extra argument, so those
        # ports are added to the primary one instead of replacing it.
        ports = []
        http_port = self.get_http_port()

        # Best effort: accept "ssl_port=444" as well as "ssl_port=<ip>:444".
        # Values that do not end in a port number are ignored here, never
        # raised on: get_port() runs on scheduling and listing paths.
        ssl_port = next(
            (
                int(m.group(1))
                for m in (
                    re.search(r'(\d+)$', arg.split('=', 1)[1].strip())
                    for arg in (self.rgw_frontend_extra_args or [])
                    if arg.startswith("ssl_port=")
                )
                if m
            ),
            None,
        )
        if not self.ssl:
            ssl_port = None

        if self.rgw_frontend_port:
            ports.append(self.rgw_frontend_port)
        elif http_port is not None or ssl_port is not None:
            ports.append(443)

        if http_port is not None:
            ports.append(http_port)
        if ssl_port is not None and ssl_port not in ports:
            ports.append(ssl_port)
        if not ports:
            ports.append(443 if self.ssl else 80)

        return ports

    def _migrate_legacy_rgw_frontend_ssl_certificate(self) -> None:

        if self.rgw_frontend_ssl_certificate is None:
            return

        from ceph.deployment.tls_utils import SSLConfigException, parse_tls_pem_bundle

        combined_cert = self.rgw_frontend_ssl_certificate
        if isinstance(combined_cert, list):
            combined_cert = '\n'.join(combined_cert)

        try:
            ssl_cert, ssl_key = parse_tls_pem_bundle(combined_cert)
        except SSLConfigException:
            # Could not migrate legacy rgw_frontend_ssl_certificate field. Leaving field unchanged.
            return

        if not (ssl_cert and ssl_key):
            # Could not migrate legacy rgw_frontend_ssl_certificate field
            # for service. We expect a PEM bundle containing both an
            # unencrypted private key and at least one certificate. Leaving
            # field unchanged.
            return

        self.ssl_cert = ssl_cert
        self.ssl_key = ssl_key
        self.certificate_source = CertificateSource.INLINE.value
        self.rgw_frontend_ssl_certificate = None

    # rgw_frontend_extra_args options that bind a fixed port
    _FIXED_PORT_KEYS = ('port', 'ssl_port', 'endpoint', 'ssl_endpoint')

    @staticmethod
    def _ports_in_extra_arg(arg: str) -> List[int]:
        """Port numbers named by a port/endpoint style frontend option.

        Understands "port=8080", "port=<ip>:8080", "endpoint=[::1]:8080" and
        the civetweb form "port=8080+8443s". Best effort: anything that
        does not look like a port is ignored and nothing is ever raised.
        """
        key, _, value = arg.partition('=')
        if key not in RGWSpec._FIXED_PORT_KEYS:
            return []
        found = []
        for token in value.split('+'):
            m = re.search(r'(?:^|:)(\d+)s?$', token.strip())
            if m:
                found.append(int(m.group(1)))
        return found

    def _validate_http_port(self) -> None:
        secondary = self.rgw_frontend_http_port
        if not secondary:
            return
        if not self.ssl:
            raise SpecValidationError(
                'Invalid rgw_frontend_http_port: Only can be enabled with SSL'
            )
        if not 1 <= secondary <= 65535:
            raise SpecValidationError(
                'Invalid rgw_frontend_http_port: must be in the range 1-65535'
            )
        primary = self.rgw_frontend_port or 443
        if primary == secondary:
            if self.rgw_frontend_port:
                same_as = 'rgw_frontend_port'
            else:
                same_as = ('rgw_frontend_port, which defaults to 443 when ssl is '
                           'enabled and it is not set')
            raise SpecValidationError(
                f'Invalid rgw_frontend_http_port: {secondary} is the same port as '
                f'{same_as}. The two ports must be different.'
            )
        # with count_per_host=N the i-th daemon on a host uses
        # (primary + i, secondary + i): the two ranges must not overlap
        count = (self.placement.count_per_host if self.placement else None) or 1
        if abs(secondary - primary) < count:
            raise SpecValidationError(
                f'Invalid rgw_frontend_http_port: ports {primary} and {secondary} '
                f'overlap when count_per_host is {count}'
            )
        if max(primary, secondary) + count - 1 > 65535:
            raise SpecValidationError(
                'Invalid rgw_frontend_http_port: port range exceeds 65535 '
                f'with count_per_host {count}'
            )

        # A fixed port in rgw_frontend_extra_args must not repeat a port that
        # is already bound, or the radosgw would try to listen on it twice.
        used = {primary: 'rgw_frontend_port', secondary: 'rgw_frontend_http_port'}
        for arg in (self.rgw_frontend_extra_args or []):
            for extra_port in self._ports_in_extra_arg(arg):
                if extra_port in used:
                    raise SpecValidationError(
                        f'Invalid rgw_frontend_extra_args: "{arg}" uses port {extra_port}, '
                        f'which is already used by {used[extra_port]}'
                    )
                used[extra_port] = f'"{arg}"'

        if count > 1:
            # Every daemon gets the same rgw_frontend_extra_args, so a fixed
            # port in there would be bound by all the daemons on the host.
            # Only the key is inspected, the value is never parsed.
            offending = sorted({
                arg.split('=', 1)[0]
                for arg in (self.rgw_frontend_extra_args or [])
                if arg.split('=', 1)[0] in self._FIXED_PORT_KEYS
            })
            if offending:
                raise SpecValidationError(
                    f'Invalid rgw_frontend_extra_args: {", ".join(offending)} cannot be '
                    'used together with rgw_frontend_http_port when count_per_host '
                    f'is {count}: every daemon on a host would bind the same fixed port'
                )

    def validate(self) -> None:

        if self.ssl and not self.ssl_cert and self.rgw_frontend_ssl_certificate:
            self._migrate_legacy_rgw_frontend_ssl_certificate()

        self._validate_http_port()

        # This validation is done after adjusting the SSL field so when
        # RGW Spec is updated with the right fields before validation
        super(RGWSpec, self).validate()

        if self.rgw_realm and not self.rgw_zone:
            raise SpecValidationError(
                    'Cannot add RGW: Realm specified but no zone specified')
        if self.rgw_zone and not self.rgw_realm:
            raise SpecValidationError('Cannot add RGW: Zone specified but no realm specified')

        if self.rgw_frontend_port is not None:
            try:
                port_val = int(self.rgw_frontend_port)
            except (TypeError, ValueError):
                port_val = None
            if port_val not in (None, 0):
                validate_port(port_val, 'rgw_frontend_port')

        if self.rgw_frontend_type is not None:
            if self.rgw_frontend_type not in ['beast', 'civetweb']:
                raise SpecValidationError(
                    'Invalid rgw_frontend_type value. Valid values are: beast, civetweb.\n'
                    'Additional rgw type parameters can be passed using rgw_frontend_extra_args.'
                )

        if self.generate_cert and not self.ssl:
            raise SpecValidationError('"ssl" field must be set to true when "generate_cert" '
                                      'is set to true')

        if self.generate_cert and self.rgw_frontend_ssl_certificate:
            raise SpecValidationError('"generate_cert" field and "rgw_frontend_ssl_certificate" '
                                      'field are mutually exclusive')

        if self.data_pool_attributes:
            if self.data_pool_attributes.get('type', 'ec') == 'ec':
                if any(attr not in self.data_pool_attributes.keys() for attr in ['k', 'm']):
                    raise SpecValidationError(
                        '"k" and "m" are required parameters for ec pool (defaults to ec pool)'
                    )
                if 'erasure_code_profile' in self.data_pool_attributes.keys():
                    raise SpecValidationError(
                        'invalid option in data_pool_attribues "erasure_code_profile"'
                        'ec profile will be generated automatically based on provided attributes'
                    )

        valid_compression_modes = ('sw', 'hw')
        if self.qat:
            compression = self.qat.get('compression')
            if compression and compression not in valid_compression_modes:
                raise SpecValidationError(
                    f"Invalid compression mode {compression}. Only 'sw' and 'hw' are allowed"
                    )

        if self.d3n_cache:
            try:
                D3NCacheSpec.from_json(self.d3n_cache)
            except D3NCacheError as e:
                raise SpecValidationError(str(e))

        verify_boolean(self.metrics_push_enabled, 'metrics_push_enabled')
        verify_int(self.metrics_push_interval, 'metrics_push_interval')
        verify_int(self.metrics_push_timeout, 'metrics_push_timeout')
        if self.metrics_push_enabled:
            if self.metrics_push_interval is not None and self.metrics_push_interval < 60:
                raise SpecValidationError(
                    'metrics_push_interval must be at least 60 seconds')
            if self.metrics_push_timeout is not None and self.metrics_push_timeout < 30:
                raise SpecValidationError(
                    'metrics_push_timeout must be at least 30 seconds')


yaml.add_representer(RGWSpec, ServiceSpec.yaml_representer)


class RGWGapListSpec(ServiceSpec):
    """
    Settings for the rgw-gap-list bucket integrity scanner.

    This service periodically runs rgw-gap-list to detect missing
    RADOS objects referenced by RGW bucket indices.
    """

    # Canonical defaults - referenced by mgr and cephadm to avoid duplication.
    DEFAULT_SCAN_INTERVAL = 1296000   # 15 days
    DEFAULT_SCAN_TIMEOUT = 86400      # 24 hours
    DEFAULT_MAX_AGE = 604800          # 7 days
    DEFAULT_NAMESPACE = 'rgw-gap-list'
    DEFAULT_INFLIGHT = 15000

    def __init__(self,
                 service_type: str = 'rgw-gap-list',
                 service_id: Optional[str] = None,
                 placement: Optional[PlacementSpec] = None,
                 unmanaged: bool = False,
                 preview_only: bool = False,
                 networks: Optional[List[str]] = None,
                 extra_container_args: Optional[GeneralArgList] = None,
                 extra_entrypoint_args: Optional[GeneralArgList] = None,
                 custom_configs: Optional[List[CustomConfig]] = None,
                 scan_interval: Optional[int] = None,
                 scan_timeout: Optional[int] = None,
                 max_age: Optional[int] = None,
                 pool: Optional[str] = None,
                 sync_pool: Optional[str] = None,
                 namespace: Optional[str] = None,
                 bucket_list: Optional[str] = None,
                 exclude_list: Optional[str] = None,
                 inflight: Optional[int] = None,
                 extra_opts: Optional[str] = None,
                 ):
        super(RGWGapListSpec, self).__init__(
            'rgw-gap-list',
            service_id=service_id,
            placement=placement,
            unmanaged=unmanaged,
            preview_only=preview_only,
            networks=networks,
            extra_container_args=extra_container_args,
            extra_entrypoint_args=extra_entrypoint_args,
            custom_configs=custom_configs,
        )

        # How often the scan runs (default: 15 days = 1296000s)
        self.scan_interval = scan_interval
        # Max time the scan can run before being killed (default: 24h)
        self.scan_timeout = scan_timeout
        # Seconds before a bucket is eligible for rescan (default: 7 days)
        self.max_age = max_age
        # Data pool(s) to scan. Required: names follow the zone
        # (<zone>.rgw.buckets.data), so there is no safe default.
        self.pool = pool
        # Pool for sync/state coordination objects. Required, same reason.
        self.sync_pool = sync_pool
        # RADOS namespace for sync objects
        self.namespace = namespace
        # Specific bucket(s) to scan
        self.bucket_list = bucket_list
        # Bucket(s) to skip
        self.exclude_list = exclude_list
        # Max async RADOS stat operations in-flight
        self.inflight = inflight
        # Additional CLI flags passed through to rgw-gap-list
        self.extra_opts = extra_opts

    def validate(self) -> None:
        super(RGWGapListSpec, self).validate()

        # The container entrypoint is sleep infinity. These args are
        # appended to that command, so sleep exits and the daemon dies.
        # Scanner flags belong in extra_opts.
        if self.extra_entrypoint_args:
            raise SpecValidationError(
                'extra_entrypoint_args is not supported for rgw-gap-list')

        verify_int(self.scan_interval, 'scan_interval')
        verify_int(self.scan_timeout, 'scan_timeout')
        verify_int(self.max_age, 'max_age')
        verify_int(self.inflight, 'inflight')

        # These have to be strings. A YAML list like pool: [pool1, pool2]
        # would get stored and then fail later when we call .split().
        for field_name in ('pool', 'sync_pool', 'namespace', 'bucket_list',
                           'exclude_list', 'extra_opts'):
            value = getattr(self, field_name)
            if value is not None and not isinstance(value, str):
                raise SpecValidationError(f'{field_name} must be a string')

        # Pool names include the zone name. Filling in default.rgw.*
        # would scan pools that do not exist on any other zone.
        if not isinstance(self.pool, str) or not self.pool.strip():
            raise SpecValidationError('pool is required')
        if not isinstance(self.sync_pool, str) or not self.sync_pool.strip():
            raise SpecValidationError('sync_pool is required')

        # Written unquoted into the OSD cap. The parser only accepts this
        # set; a ':' or similar makes auth reject the key after the spec
        # is already saved.
        if (self.namespace
                and not re.fullmatch(r'[a-zA-Z0-9_./-]+', self.namespace)):
            raise SpecValidationError(
                'namespace may contain only ASCII letters, digits, '
                '_, ., / and -')

        if self.scan_interval is not None and self.scan_interval < 300:
            raise SpecValidationError(
                'scan_interval must be at least 300 seconds')
        if self.scan_timeout is not None and self.scan_timeout < 60:
            raise SpecValidationError(
                'scan_timeout must be at least 60 seconds')
        if self.max_age is not None and self.max_age < 0:
            raise SpecValidationError(
                'max_age must be non-negative')
        if self.inflight is not None and self.inflight < 1:
            raise SpecValidationError(
                'inflight must be at least 1')

        # Compare the *effective* values (fall back to the canonical
        # defaults when a field is unset), otherwise a spec that sets only
        # a small scan_interval would silently inherit the much larger
        # default scan_timeout and violate this invariant unnoticed.
        effective_interval = (
            self.scan_interval if self.scan_interval is not None
            else self.DEFAULT_SCAN_INTERVAL)
        effective_timeout = (
            self.scan_timeout if self.scan_timeout is not None
            else self.DEFAULT_SCAN_TIMEOUT)
        if effective_timeout >= effective_interval:
            raise SpecValidationError(
                'scan_timeout must be less than scan_interval '
                f'(effective timeout={effective_timeout}, '
                f'interval={effective_interval})')

        if self.extra_opts is not None:
            # Reject shell metacharacters to prevent injection.
            # Only simple flags like '-vv' or '--debug' are allowed.
            bad = set(self.extra_opts) & set(';|&$`\\(){}!<>\n\r')
            if bad:
                raise SpecValidationError(
                    f'extra_opts contains disallowed characters: '
                    f'{" ".join(sorted(bad))}')
            # Catch bad quoting here. Deploy uses the same split, and a
            # broken value would make the run script fail on every scan.
            try:
                shlex.split(self.extra_opts)
            except ValueError as e:
                raise SpecValidationError(
                    f'extra_opts has invalid quoting: {e}')

    def to_json(self) -> "OrderedDict[str, Any]":
        # ServiceSpec.to_json() drops falsy values, which would discard
        # max_age=0 (rescan every bucket) on save and reload.
        ret = super(RGWGapListSpec, self).to_json()
        if self.max_age == 0:
            ret.setdefault('spec', {})['max_age'] = 0
        return ret


yaml.add_representer(RGWGapListSpec, ServiceSpec.yaml_representer)


class NvmeofServiceSpec(ServiceSpec):
    def __init__(self,
                 service_type: str = 'nvmeof',
                 service_id: Optional[str] = None,
                 name: Optional[str] = None,
                 group: Optional[str] = None,
                 addr: Optional[str] = None,
                 addr_map: Optional[Dict[str, str]] = None,
                 port: Optional[int] = None,
                 pool: Optional[str] = None,
                 enable_auth: bool = False,
                 enable_encryption: bool = False,
                 encryption_key_path: Optional[str] = None,
                 ssl: Optional[bool] = False,
                 certificate_source: Optional[str] = None,
                 custom_sans: Optional[List[str]] = None,
                 ssl_cert: Optional[str] = None,
                 ssl_key: Optional[str] = None,
                 state_update_notify: Optional[bool] = True,
                 state_update_interval_sec: Optional[int] = 5,
                 break_update_interval_sec: Optional[int] = 25,
                 enable_spdk_discovery_controller: Optional[bool] = False,
                 encryption_key: Optional[str] = None,
                 rebalance_period_sec: Optional[int] = 7,
                 max_gws_in_grp: Optional[int] = 16,
                 max_ns_to_change_lb_grp: Optional[int] = 8,
                 abort_on_errors: Optional[bool] = True,
                 abort_on_update_error: Optional[bool] = True,
                 omap_file_ignore_unlock_errors: Optional[bool] = False,
                 omap_file_lock_on_read: Optional[bool] = True,
                 omap_file_lock_duration: Optional[int] = 40,
                 omap_file_lock_retries: Optional[int] = 30,
                 omap_file_lock_retry_sleep_interval: Optional[float] = 1.0,
                 omap_file_update_reloads: Optional[int] = 10,
                 omap_file_update_attempts: Optional[int] = 500,
                 enable_prometheus_exporter: Optional[bool] = True,
                 prometheus_port: Optional[int] = 10008,
                 prometheus_stats_interval: Optional[int] = 10,
                 prometheus_frequency_slow_down_factor: Optional[float] = 3.0,
                 prometheus_cycles_to_adjust_speed: Optional[int] = 3,
                 prometheus_startup_delay: Optional[int] = 240,
                 prometheus_connection_list_cache_expiration: Optional[int] = 60,
                 bdevs_per_cluster: Optional[int] = None,
                 flat_bdevs_per_cluster: Optional[int] = None,
                 cluster_connections: Optional[int] = None,
                 verify_nqns: Optional[bool] = True,
                 verify_keys: Optional[bool] = True,
                 verify_listener_ip: Optional[bool] = True,
                 listener_network_masks: Optional[List[str]] = None,
                 allowed_consecutive_spdk_ping_failures: Optional[int] = 1,
                 spdk_ping_interval_in_seconds: Optional[float] = 2.0,
                 ping_spdk_under_lock: Optional[bool] = False,
                 max_hosts_per_namespace: Optional[int] = 16,
                 max_namespaces_with_netmask: Optional[int] = 1000,
                 max_subsystems: Optional[int] = 128,
                 max_hosts: Optional[int] = 2048,
                 max_namespaces: Optional[int] = 4096,
                 max_namespaces_per_subsystem: Optional[int] = 512,
                 max_hosts_per_subsystem: Optional[int] = 128,
                 subsystem_cache_expiration: Optional[int] = 30,
                 force_tls: Optional[bool] = False,
                 max_message_length_in_mb: Optional[int] = 4,
                 io_stats_enabled: Optional[bool] = True,
                 degrade_namespace_on_kmip_error: Optional[bool] = True,
                 fail_io_for_degraded_namespace: Optional[bool] = True,
                 resize_degraded_namespace: Optional[bool] = True,
                 verify_image_encryption_settings: Optional[bool] = True,
                 verify_pool_applications: Optional[bool] = True,
                 allowed_pool_applications: Optional[List[str]] = [],
                 server_key: Optional[str] = None,
                 server_cert: Optional[str] = None,
                 client_key: Optional[str] = None,
                 client_cert: Optional[str] = None,
                 root_ca_cert: Optional[str] = None,
                 # unused and duplicate of tgt_path below, consider removing
                 spdk_path: Optional[str] = None,
                 spdk_mem_size: Optional[int] = None,
                 spdk_huge_pages: Optional[int] = None,
                 tgt_path: Optional[str] = None,
                 spdk_timeout: Optional[float] = 60.0,
                 spdk_log_level: Optional[str] = '',
                 spdk_protocol_log_level: Optional[str] = 'WARNING',
                 spdk_log_file_dir: Optional[str] = '',
                 rpc_socket_dir: Optional[str] = '/var/tmp/',
                 rpc_socket_name: Optional[str] = 'spdk.sock',
                 conn_retries: Optional[int] = 10,
                 transports: Optional[str] = 'tcp',
                 transport_tcp_options: Optional[Dict[str, int]] =
                 {"in_capsule_data_size": 8192, "max_io_qpairs_per_ctrlr": 7},
                 enable_dsa_acceleration: bool = False,
                 rbd_with_crc32c: bool = True,
                 tgt_cmd_extra_args: Optional[str] = None,
                 iobuf_options: Optional[Dict[str, int]] = None,
                 sock_impl_options: Optional[Dict[str, Dict[str, int]]] = None,
                 qos_timeslice_in_usecs: Optional[int] = 0,
                 notifications_interval: Optional[int] = 60,
                 cnc_enable: bool = False,
                 cnc_rate_limiter_bytes: Optional[int] = 100000000,
                 cnc_chunk_blocks: Optional[int] = 512,
                 cnc_parallel_chunks: Optional[int] = 8,
                 discovery_addr: Optional[str] = None,
                 discovery_addr_map: Optional[Dict[str, str]] = None,
                 discovery_port: Optional[int] = None,
                 discovery_bind_retries_limit: Optional[int] = 10,
                 discovery_bind_sleep_interval: Optional[float] = 0.5,
                 abort_discovery_on_errors: Optional[bool] = True,
                 log_level: Optional[str] = 'INFO',
                 log_files_enabled: Optional[bool] = True,
                 log_files_rotation_enabled: Optional[bool] = True,
                 verbose_log_messages: Optional[bool] = True,
                 max_log_file_size_in_mb: Optional[int] = 10,
                 max_log_files_count: Optional[int] = 20,
                 max_log_directory_backups: Optional[int] = 10,
                 log_directory: Optional[str] = '/var/log/ceph/',
                 monitor_timeout: Optional[float] = 1.0,
                 enable_monitor_client: bool = True,
                 monitor_client_log_file_dir: Optional[str] = '',
                 kmip_cert_dir: Optional[str] = './certs/kmip/{server_name}',
                 placement: Optional[PlacementSpec] = None,
                 unmanaged: bool = False,
                 preview_only: bool = False,
                 config: Optional[Dict[str, str]] = None,
                 networks: Optional[List[str]] = None,
                 extra_container_args: Optional[GeneralArgList] = None,
                 extra_entrypoint_args: Optional[GeneralArgList] = None,
                 custom_configs: Optional[List[CustomConfig]] = None,
                 ):
        assert service_type == 'nvmeof'
        super(NvmeofServiceSpec, self).__init__('nvmeof', service_id=service_id,
                                                ssl=ssl,
                                                certificate_source=certificate_source,
                                                ssl_cert=ssl_cert,
                                                ssl_key=ssl_key,
                                                custom_sans=custom_sans,
                                                placement=placement, unmanaged=unmanaged,
                                                preview_only=preview_only,
                                                config=config, networks=networks,
                                                extra_container_args=extra_container_args,
                                                extra_entrypoint_args=extra_entrypoint_args,
                                                custom_configs=custom_configs)

        #: RADOS pool where ceph-nvmeof config data is stored (use '.nvmeof' as default).
        self.pool = pool or '.nvmeof'
        #: ``addr`` address of the nvmeof gateway
        self.addr = addr
        #: ``addr_map`` per node address map of the nvmeof gateways
        self.addr_map = addr_map
        #: ``port`` port of the nvmeof gateway
        self.port = port or 5500
        #: ``name`` name of the nvmeof gateway
        self.name = name
        #: ``group`` name of the nvmeof gateway
        self.group = group or ''
        #: ``enable_auth`` enables user authentication on nvmeof gateway
        self.enable_auth = enable_auth

        #: ``enable_encryption`` enables encryption for the NVMe-oF gateway
        self.enable_encryption = enable_encryption

        #: ``encryption_key_path`` is the absolute host-side path to an externally
        #: managed encryption key file used when ``enable_encryption`` is enabled
        self.encryption_key_path = encryption_key_path
        self.ssl = ssl or enable_auth  # to force enabling ssl field when auth is enabled
        #: ``state_update_notify`` enables automatic update from OMAP in nvmeof gateway
        self.state_update_notify = state_update_notify
        #: ``state_update_interval_sec`` number of seconds to check for updates in OMAP
        self.state_update_interval_sec = state_update_interval_sec
        #: ``break_update_interval_sec`` break updates longet than this interval to yield CPU
        self.break_update_interval_sec = break_update_interval_sec
        #: ``enable_spdk_discovery_controller`` SPDK or ceph-nvmeof discovery service
        self.enable_spdk_discovery_controller = enable_spdk_discovery_controller
        #: ``encryption_key`` gateway encryption key
        self.encryption_key = encryption_key
        #: ``rebalance_period_sec`` number of seconds between cycles of auto namesapce rebalancing
        self.rebalance_period_sec = rebalance_period_sec
        #: ``max_gws_in_grp`` max number of gateways in one group
        self.max_gws_in_grp = max_gws_in_grp
        #: ``max_ns_to_change_lb_grp`` max number of namespaces before switching to a new lb group
        self.max_ns_to_change_lb_grp = max_ns_to_change_lb_grp
        #: ``enable_prometheus_exporter`` enables Prometheus exporter
        self.enable_prometheus_exporter = enable_prometheus_exporter
        #: ``prometheus_port`` Prometheus port
        self.prometheus_port = prometheus_port or 10008
        #: ``prometheus_stats_interval`` Prometheus get stats interval
        self.prometheus_stats_interval = prometheus_stats_interval
        #: ``prometheus_frequency_slow_down_factor`` Ratio between get stats and the interval
        self.prometheus_frequency_slow_down_factor = prometheus_frequency_slow_down_factor
        #: ``prometheus_cycles_to_adjust_speed`` Number of slow cycles before adjusting interval
        self.prometheus_cycles_to_adjust_speed = prometheus_cycles_to_adjust_speed
        #: ``prometheus_startup_delay`` Prometheus startup delay, in seconds
        self.prometheus_startup_delay = prometheus_startup_delay
        #: ``prometheus_connection_list_cache_expiration`` Expiration time of connection list cache
        self.prometheus_connection_list_cache_expiration = \
            prometheus_connection_list_cache_expiration
        #: ``verify_nqns`` enables verification of subsystem and host NQNs for validity
        self.verify_nqns = verify_nqns
        #: ``verify_keys`` enables verification of PSJ and DHCHAP keys in the gateway
        self.verify_keys = verify_keys
        #: ``verify_listener_ip`` enables verification of listener IP address
        self.verify_listener_ip = verify_listener_ip
        #: ``listener_network_masks`` subnets for subsystems using use_conf_listener_network_masks
        self.listener_network_masks = listener_network_masks
        #: ``abort_on_errors`` abort gateway in case of errors
        self.abort_on_errors = abort_on_errors
        #: ``abort_on_update_error`` abort gateway in case of an error during update
        self.abort_on_update_error = abort_on_update_error
        #: ``omap_file_ignore_unlock_errors`` ignore errors when unlocking the OMAP file
        self.omap_file_ignore_unlock_errors = omap_file_ignore_unlock_errors
        #: ``omap_file_lock_on_read`` lock omap when reading its content
        self.omap_file_lock_on_read = omap_file_lock_on_read
        #: ``omap_file_lock_duration`` number of seconds before automatically unlock OMAP file lock
        self.omap_file_lock_duration = omap_file_lock_duration
        #: ``omap_file_lock_retries`` number of retries to lock OMAP file before giving up
        self.omap_file_lock_retries = omap_file_lock_retries
        #: ``omap_file_lock_retry_sleep_interval`` seconds to wait before retrying to lock OMAP
        self.omap_file_lock_retry_sleep_interval = omap_file_lock_retry_sleep_interval
        #: ``omap_file_update_reloads`` number of attempts to lock OMAP when it differs from local
        self.omap_file_update_reloads = omap_file_update_reloads
        #: ``omap_file_update_attempts`` attempts to update local state when it differs from OMAP
        self.omap_file_update_attempts = omap_file_update_attempts
        #: ``max_hosts_per_namespace`` max number of hosts per namespace
        self.max_hosts_per_namespace = max_hosts_per_namespace
        #: ``max_namespaces_with_netmask`` max number of namespaces which are not auto visible
        self.max_namespaces_with_netmask = max_namespaces_with_netmask
        #: ``max_subsystems`` max number of subsystems
        self.max_subsystems = max_subsystems
        #: ``max_hosts`` max number of hosts on all subsystems
        self.max_hosts = max_hosts
        #: ``max_namespaces`` max number of namespaces on all subsystems
        self.max_namespaces = max_namespaces
        #: ``max_namespaces_per_subsystem`` max number of namespaces per one subsystem
        self.max_namespaces_per_subsystem = max_namespaces_per_subsystem
        #: ``max_hosts_per_subsystem`` max number of hosts per subsystems
        self.max_hosts_per_subsystem = max_hosts_per_subsystem
        #: ``subsystem_cache_expiration`` number of seconds before subsystems cache expires
        self.subsystem_cache_expiration = subsystem_cache_expiration
        #: ``force_tls`` force using TLS when adding hosts and listeners
        self.force_tls = force_tls
        #: ``max_message_length_in_mb`` max protobuf message length, in mb
        self.max_message_length_in_mb = max_message_length_in_mb
        #: ``io_stats_enabled`` enables controller IO statistics
        self.io_stats_enabled = io_stats_enabled
        #: ``degrade_namespace_on_kmip_error`` on a KMIP key error in update, create a degraded ns
        self.degrade_namespace_on_kmip_error = degrade_namespace_on_kmip_error
        #: ``fail_io_for_degraded_namespace`` fail all IOs done on degraded namespaces
        self.fail_io_for_degraded_namespace = fail_io_for_degraded_namespace
        #: ``resize_degraded_namespace`` resize degraded ns to accommodate for encryption tables
        self.resize_degraded_namespace = resize_degraded_namespace
        #: ``verify_image_encryption_settings`` verify encryption setting of ns before calling SPDK
        self.verify_image_encryption_settings = verify_image_encryption_settings
        #: ``verify_pool_applications`` verify pool only has allowed applications enabled
        self.verify_pool_applications = verify_pool_applications
        #: ``allowed_pool_applications`` allowed applications on pool
        self.allowed_pool_applications = allowed_pool_applications
        #: ``allowed_consecutive_spdk_ping_failures`` # of ping failures before aborting gateway
        self.allowed_consecutive_spdk_ping_failures = allowed_consecutive_spdk_ping_failures
        #: ``spdk_ping_interval_in_seconds`` sleep interval in seconds between SPDK pings
        self.spdk_ping_interval_in_seconds = spdk_ping_interval_in_seconds
        #: ``ping_spdk_under_lock`` whether or not we should perform SPDK ping under the RPC lock
        self.ping_spdk_under_lock = ping_spdk_under_lock
        #  spdk to ceph connection mapping
        #: see
        #: https://github.com/ceph/ceph-nvmeof?tab=readme-ov-file#mapping-spdk-bdevs-into-a-ceph-rados-cluster-context # noqa: E501
        #: ``bdevs_per_cluster`` number of bdevs per cluster
        self.bdevs_per_cluster = bdevs_per_cluster
        #: ``flat_bdevs_per_cluster`` number of bdevs per cluster, ignore ANA group
        self.flat_bdevs_per_cluster = flat_bdevs_per_cluster
        #: ``cluster_connections`` number of ceph cluster connections
        self.cluster_connections = cluster_connections
        # set default only if all spdk alloc stratgies are None (no parameters explicitly defined)
        if all([
            self.bdevs_per_cluster is None,
            self.flat_bdevs_per_cluster is None,
            self.cluster_connections is None
        ]):
            self.cluster_connections = 32
        #: ``server_key`` gateway server key
        self.server_key = server_key
        #: ``server_cert`` gateway server certificate
        self.server_cert = server_cert
        #: ``ssl_cert`` gateway TLS server certificate
        self.ssl_cert = ssl_cert or server_cert
        #: ``ssl_key`` gateway TLS server key
        self.ssl_key = ssl_key or server_key
        #: ``client_key`` client key
        self.client_key = client_key
        #: ``client_cert`` client certificate
        self.client_cert = client_cert
        #: ``root_ca_cert`` CA cert for server/client certs
        self.root_ca_cert = root_ca_cert
        #: ``spdk_path`` path is unused and duplicate of tgt_path below, consider removing
        self.spdk_path = spdk_path or '/usr/local/bin/nvmf_tgt'
        #: ``spdk_mem_size`` memory size in MB for DPDK
        self.spdk_mem_size = spdk_mem_size
        #: ``spdk_huge_pages`` huge pages count to be be used by SPDK
        self.spdk_huge_pages = spdk_huge_pages
        #: ``tgt_path`` nvmeof target path
        self.tgt_path = tgt_path or '/usr/local/bin/nvmf_tgt'
        #: ``spdk_timeout`` SPDK connectivity timeout
        self.spdk_timeout = spdk_timeout
        #: ``spdk_log_level`` the SPDK log level
        self.spdk_log_level = spdk_log_level
        #: ``spdk_protocol_log_level`` the SPDK protocol log level
        self.spdk_protocol_log_level = spdk_protocol_log_level or 'WARNING'
        #: ``spdk_log_file_dir`` the SPDK log output file file directory
        self.spdk_log_file_dir = spdk_log_file_dir
        #: ``rpc_socket_dir`` the SPDK RPC socket file directory
        self.rpc_socket_dir = rpc_socket_dir or '/var/tmp/'
        #: ``rpc_socket_name`` the SPDK RPC socket file name
        self.rpc_socket_name = rpc_socket_name or 'spdk.sock'
        #: ``conn_retries`` ceph connection retries number
        self.conn_retries = conn_retries
        #: ``transports`` tcp
        self.transports = transports
        #: List of extra arguments for transports in the form opt=value
        self.transport_tcp_options: Optional[Dict[str, int]] = transport_tcp_options
        #: ``enable_dsa_acceleration`` enable  dsa acceleration
        self.enable_dsa_acceleration = enable_dsa_acceleration
        #: ``rbd_with_crc32c`` enable RBD CRC32C checksum reuse optimization
        self.rbd_with_crc32c = rbd_with_crc32c
        #: ``tgt_cmd_extra_args`` extra arguments for the nvmf_tgt process
        self.tgt_cmd_extra_args = tgt_cmd_extra_args
        #: List of extra arguments for SPDK iobuf in the form opt=value
        self.iobuf_options: Optional[Dict[str, int]] = iobuf_options
        #: List of extra arguments for SPDK socket implementation options
        self.sock_impl_options: Optional[Dict[str, Dict[str, int]]] = sock_impl_options
        #: ``qos_timeslice_in_usecs`` timeslice for QOS code, in micro seconds
        self.qos_timeslice_in_usecs = qos_timeslice_in_usecs
        #: ``notifications_interval`` read SPDK notifications interval, in seconds
        self.notifications_interval = notifications_interval
        #: ``cnc_enable`` enable CNC feature in SPDK
        self.cnc_enable = cnc_enable
        #: ``cnc_rate_limiter_bytes`` CNC rate limiter in bytes
        self.cnc_rate_limiter_bytes = cnc_rate_limiter_bytes
        #: ``cnc_chunk_blocks`` CNC chunk blocks
        self.cnc_chunk_blocks = cnc_chunk_blocks
        #: ``cnc_parallel_chunks`` CNC parallel chunk
        self.cnc_parallel_chunks = cnc_parallel_chunks
        #: ``discovery_addr`` address of the discovery service
        self.discovery_addr = discovery_addr
        #: ``discovery_addr_map`` per node address map of the discovery service
        self.discovery_addr_map = discovery_addr_map
        #: ``discovery_port`` port of the discovery service
        self.discovery_port = discovery_port or 8009
        #: ``discovery_bind_retries_limit`` how many times to keep trying bind the discovery port
        self.discovery_bind_retries_limit = discovery_bind_retries_limit
        #: ``discovery_bind_sleep_interval`` seconds to wait between each bind attempt
        self.discovery_bind_sleep_interval = discovery_bind_sleep_interval
        #: ``abort_discovery_on_errors`` abort discovery service in case of errors
        self.abort_discovery_on_errors = abort_discovery_on_errors
        #: ``log_level`` the nvmeof gateway log level
        self.log_level = log_level or 'INFO'
        #: ``log_files_enabled`` enables the usage of files to keep the nameof gateway log
        self.log_files_enabled = log_files_enabled
        #: ``log_files_rotation_enabled`` enables rotation of log files when pass the size limit
        self.log_files_rotation_enabled = log_files_rotation_enabled
        #: ``verbose_log_messages`` add more details to the nvmeof gateway log message
        self.verbose_log_messages = verbose_log_messages
        #: ``max_log_file_size_in_mb`` max size in MB before starting a new log file
        self.max_log_file_size_in_mb = max_log_file_size_in_mb
        #: ``max_log_files_count`` max log files to keep before overriding them
        self.max_log_files_count = max_log_files_count
        #: ``max_log_directory_backups`` max directories for old gateways with same name to keep
        self.max_log_directory_backups = max_log_directory_backups
        #: ``log_directory`` directory for keeping nameof gateway log files
        self.log_directory = log_directory or '/var/log/ceph/'
        #: ``monitor_timeout`` monitor connectivity timeout
        self.monitor_timeout = monitor_timeout
        #: ``enable_monitor_client`` whether to connect to the ceph monitor or not
        self.enable_monitor_client = enable_monitor_client
        #: ``monitor_client_log_file_dir`` the monitor client log output file file directory
        self.monitor_client_log_file_dir = monitor_client_log_file_dir
        #: ``kmip_cert_dir`` directory for KMIP servers keys and certificates
        self.kmip_cert_dir = kmip_cert_dir

    def get_port_start(self) -> List[int]:
        return [self.port, 4420, self.discovery_port, self.prometheus_port]

    def verify_spdk_ceph_connection_allocation(self) -> None:
        """
        Validate that exactly one of bdevs_per_cluster, flat_bdevs_per_cluster, or
        cluster_connections is defined (not None), and that the defined parameter
        is a positive integer.

        Raises:
            SpecValidationError: If zero or more than one parameter is defined,
                                or if the defined parameter is not a positive integer.
        """
        defined_vars = [
            ('bdevs_per_cluster', self.bdevs_per_cluster),
            ('flat_bdevs_per_cluster', self.flat_bdevs_per_cluster),
            ('cluster_connections', self.cluster_connections)
        ]

        defined_count = sum(1 for _, value in defined_vars if value is not None)

        if defined_count != 1:
            raise SpecValidationError(
                "Exactly one of 'bdevs_per_cluster', 'flat_bdevs_per_cluster', or "
                "'cluster_connections' must be defined (not None); others must be None. "
                f"Found {defined_count} defined parameters."
            )

        # validate the defined parameter
        for name, value in defined_vars:
            if value is not None:
                verify_positive_int(value, name)
                break  # only one should be defined, so we can stop after validating it

    def to_json(self) -> OrderedDict[str, Any]:
        data = super().to_json()
        spec = data.setdefault('spec', {})

        if self.certificate_source == CertificateSource.INLINE.value:
            if self.ssl:
                if self.server_cert and self.server_key:
                    spec['server_cert'] = self.server_cert
                    spec['server_key'] = self.server_key
                else:
                    spec['ssl_cert'] = self.ssl_cert
                    spec['ssl_key'] = self.ssl_key

            if self.enable_auth:
                spec['client_cert'] = self.client_cert
                spec['client_key'] = self.client_key
                spec['root_ca_cert'] = self.root_ca_cert

        return data

    def validate(self) -> None:
        #  TODO: what other parameters should be validated as part of this function?
        super(NvmeofServiceSpec, self).validate()

        if not self.pool:
            raise SpecValidationError('Cannot add NVMEOF: No Pool specified')

        verify_boolean(self.enable_auth, "Enable authentication")
        verify_boolean(self.enable_encryption, "Enable encryption")

        if self.encryption_key and self.encryption_key_path:
            raise SpecValidationError(
                'encryption_key and encryption_key_path cannot both be set'
            )

        if self.enable_encryption:
            if not self.encryption_key_path and not self.encryption_key:
                raise SpecValidationError(
                    'enable_encryption=true requires either encryption_key_path or encryption_key'
                )
            if self.encryption_key_path and not self.encryption_key_path.startswith('/'):
                raise SpecValidationError(
                    'encryption_key_path must be an absolute path'
                )
        elif self.encryption_key_path:
            raise SpecValidationError(
                'encryption_key_path requires enable_encryption=true'
            )

        if self.enable_auth or self.ssl:
            if self.certificate_source == CertificateSource.INLINE.value:
                if not all([self.server_key, self.server_cert, self.client_key,
                            self.client_cert, self.root_ca_cert]):
                    err_msg = 'enable_auth is true but '
                    for cert_key_attr in ['ssl_key', 'ssl_cert', 'client_key',
                                          'client_cert', 'root_ca_cert']:
                        val = getattr(self, cert_key_attr, None)
                        if val is None or val == "":
                            err_msg += f'{cert_key_attr}, '
                    err_msg += 'attribute(s) not set in the spec'
                    raise SpecValidationError(err_msg)

        if self.transports not in ['tcp']:
            raise SpecValidationError('Invalid transport. Valid values are tcp')

        verify_enum(self.log_level, "log level", ['debug', 'info', 'warning', 'error', 'critical'])
        verify_enum(self.spdk_log_level, "SPDK log level",
                    ['DEBUG', 'INFO', 'WARNING', 'ERROR', 'NOTICE'])
        verify_enum(self.spdk_protocol_log_level, "SPDK protocol log level",
                    ['DEBUG', 'INFO', 'WARNING', 'ERROR', 'NOTICE'])
        self.verify_spdk_ceph_connection_allocation()
        verify_non_negative_int(self.qos_timeslice_in_usecs, "QOS timeslice")
        verify_non_negative_int(self.notifications_interval, "SPDK notifications interval")
        verify_boolean(self.cnc_enable, "Enable CNC")
        verify_non_negative_int(self.cnc_rate_limiter_bytes, "CNC rate limiter")
        verify_non_negative_int(self.cnc_chunk_blocks, "CNC chunk blocks")
        verify_non_negative_int(self.cnc_parallel_chunks, "CNC parallel chunks")

        verify_non_negative_number(self.spdk_ping_interval_in_seconds, "SPDK ping interval")
        if (
            self.spdk_ping_interval_in_seconds is not None
            and self.spdk_ping_interval_in_seconds < 1.0
        ):
            raise SpecValidationError("SPDK ping interval should be at least 1 second")

        verify_non_negative_int(self.allowed_consecutive_spdk_ping_failures,
                                "Allowed consecutive SPDK ping failures")
        if (
            self.allowed_consecutive_spdk_ping_failures is not None
            and self.allowed_consecutive_spdk_ping_failures < 1
        ):
            raise SpecValidationError("Allowed consecutive SPDK ping failures should be at least 1")

        verify_non_negative_int(self.state_update_interval_sec, "State update interval")
        verify_non_negative_int(self.break_update_interval_sec, "Break long updates interval")
        verify_non_negative_int(self.rebalance_period_sec, "Rebalance period")
        verify_non_negative_int(self.max_gws_in_grp, "Max gateways in group")
        verify_non_negative_int(self.max_ns_to_change_lb_grp,
                                "Max namespaces to change load balancing group")
        verify_boolean(self.abort_on_errors, "Abort gateway on errors")
        verify_boolean(self.abort_on_update_error, "Abort gateway on an update error")
        verify_boolean(self.omap_file_ignore_unlock_errors, "Ignore OMAP file unlock errors")
        verify_boolean(self.omap_file_lock_on_read, "Lock OMAP on read")
        verify_non_negative_int(self.omap_file_lock_duration, "OMAP file lock duration")
        verify_non_negative_number(self.omap_file_lock_retry_sleep_interval,
                                   "OMAP file lock sleep interval")
        verify_non_negative_int(self.omap_file_lock_retries, "OMAP file lock retries")
        verify_non_negative_int(self.omap_file_update_reloads, "OMAP file reloads")
        verify_non_negative_int(self.omap_file_update_attempts, "local state updates on reload")
        verify_non_negative_number(self.spdk_timeout, "SPDK timeout")
        verify_non_negative_int(self.max_log_file_size_in_mb, "Log file size")
        verify_non_negative_int(self.max_log_files_count, "Log files count")
        verify_non_negative_int(self.max_log_directory_backups, "Log file directory backups")
        verify_non_negative_int(self.max_hosts_per_namespace, "Max hosts per namespace")
        verify_non_negative_int(self.max_namespaces_with_netmask, "Max namespaces with netmask")
        verify_positive_int(self.max_subsystems, "Max subsystems")
        verify_positive_int(self.max_hosts, "Max hosts")
        verify_positive_int(self.max_namespaces, "Max namespaces")
        verify_positive_int(self.max_namespaces_per_subsystem, "Max namespaces per subsystem")
        max_per_subsys = self.max_namespaces_per_subsystem
        if max_per_subsys is not None and max_per_subsys > 2048:
            raise SpecValidationError("Max namespaces per subsystem can't be "
                                      "greater than 2048")
        verify_positive_int(self.max_hosts_per_subsystem, "Max hosts per subsystem")
        verify_non_negative_number(self.subsystem_cache_expiration,
                                   "Subsystem cache expiration period")
        verify_boolean(self.force_tls, "Force TLS")
        verify_positive_int(self.max_message_length_in_mb, "Max protocol message length")
        verify_boolean(self.io_stats_enabled, "Enable IO statistics")
        verify_boolean(self.degrade_namespace_on_kmip_error, "Degrade namespace on KMIP error")
        verify_boolean(self.fail_io_for_degraded_namespace, "Fail IOs on degraded namespaces")
        verify_boolean(self.resize_degraded_namespace,
                       "Resize degraded namespaces to accommodate for encryption tables")
        verify_boolean(self.verify_image_encryption_settings,
                       "Verify namespace encryption settings in the gateway")
        verify_boolean(self.verify_pool_applications, "Verify pool applications")
        verify_non_negative_number(self.monitor_timeout, "Monitor timeout")
        verify_non_negative_int(self.port, "Port")
        verify_non_negative_int(self.discovery_port, "Discovery port")
        verify_int(self.discovery_bind_retries_limit, "Discovery port bind retries limit")
        verify_non_negative_number(self.discovery_bind_sleep_interval,
                                   "Sleep between discovery port bind retries")
        verify_boolean(self.abort_discovery_on_errors, "Abort discovery service on errors")
        verify_non_negative_int(self.prometheus_port, "Prometheus port")
        verify_non_negative_int(self.prometheus_stats_interval, "Prometheus stats interval")
        verify_non_negative_number(self.prometheus_frequency_slow_down_factor,
                                   "Prometheus stats interval factor")
        verify_non_negative_int(self.prometheus_cycles_to_adjust_speed,
                                "Prometheus count of slow cycles before adjusting")
        verify_non_negative_int(self.prometheus_startup_delay, "Prometheus startup delay")
        verify_boolean(self.state_update_notify, "State update notify")
        verify_boolean(self.enable_spdk_discovery_controller, "Enable SPDK discovery controller")
        verify_boolean(self.enable_prometheus_exporter, "Enable Prometheus exporter")
        verify_boolean(self.verify_nqns, "Verify NQNs")
        verify_boolean(self.verify_keys, "Verify Keys")
        verify_boolean(self.verify_listener_ip, "Verify listener IP address")
        for subnet in (self.listener_network_masks or []):
            try:
                ip_network(subnet, strict=False)
            except ValueError:
                raise SpecValidationError(
                    f'Invalid listener_network_masks: "{subnet}"')
        verify_boolean(self.log_files_enabled, "Log files enabled")
        verify_boolean(self.log_files_rotation_enabled, "Log files rotation enabled")
        verify_boolean(self.verbose_log_messages, "Verbose log messages")
        verify_boolean(self.enable_monitor_client, "Enable monitor client")
        verify_boolean(self.enable_dsa_acceleration, "Enable DSA acceleration")
        verify_boolean(self.rbd_with_crc32c, "Enable RBD CRC32C checksum reuse")
        verify_positive_int(self.spdk_mem_size, "SPDK memory size")
        verify_positive_int(self.spdk_huge_pages, "SPDK huge pages count")
        if self.spdk_mem_size and self.spdk_huge_pages:
            raise SpecValidationError(
                '"spdk_mem_size" and "spdk_huge_pages" are mutually exclusive'
                )


yaml.add_representer(NvmeofServiceSpec, ServiceSpec.yaml_representer)


class IscsiServiceSpec(ServiceSpec):
    def __init__(self,
                 service_type: str = 'iscsi',
                 service_id: Optional[str] = None,
                 pool: Optional[str] = None,
                 trusted_ip_list: Optional[str] = None,
                 api_port: Optional[int] = 5000,
                 api_user: Optional[str] = 'admin',
                 api_password: Optional[str] = 'admin',
                 api_secure: Optional[bool] = None,
                 ssl: Optional[bool] = False,
                 ssl_cert: Optional[str] = None,
                 ssl_key: Optional[str] = None,
                 certificate_source: Optional[str] = None,
                 custom_sans: Optional[List[str]] = None,
                 placement: Optional[PlacementSpec] = None,
                 unmanaged: bool = False,
                 preview_only: bool = False,
                 config: Optional[Dict[str, str]] = None,
                 networks: Optional[List[str]] = None,
                 extra_container_args: Optional[GeneralArgList] = None,
                 extra_entrypoint_args: Optional[GeneralArgList] = None,
                 custom_configs: Optional[List[CustomConfig]] = None,
                 ):
        assert service_type == 'iscsi'
        super(IscsiServiceSpec, self).__init__('iscsi', service_id=service_id,
                                               placement=placement, unmanaged=unmanaged,
                                               ssl=ssl,
                                               ssl_cert=ssl_cert,
                                               ssl_key=ssl_key,
                                               certificate_source=certificate_source,
                                               custom_sans=custom_sans,
                                               preview_only=preview_only,
                                               config=config, networks=networks,
                                               extra_container_args=extra_container_args,
                                               extra_entrypoint_args=extra_entrypoint_args,
                                               custom_configs=custom_configs)

        #: RADOS pool where ceph-iscsi config data is stored.
        self.pool = pool
        #: list of trusted IP addresses
        self.trusted_ip_list = trusted_ip_list
        #: ``api_port`` as defined in the ``iscsi-gateway.cfg``
        self.api_port = api_port
        #: ``api_user`` as defined in the ``iscsi-gateway.cfg``
        self.api_user = api_user
        #: ``api_password`` as defined in the ``iscsi-gateway.cfg``
        self.api_password = api_password
        #: ``api_secure`` as defined in the ``iscsi-gateway.cfg``
        self.api_secure = api_secure

        if not self.api_secure and self.ssl_cert and self.ssl_key:
            self.api_secure = True

        # for backward compatibility we also pick the value of api_secure
        # as in old Specs ssl field didn't exist and api_secure was used
        # to enable/disable API security
        self.ssl = self.ssl or self.api_secure

    def get_port_start(self) -> List[int]:
        return [self.api_port or 5000]

    def validate(self) -> None:
        super(IscsiServiceSpec, self).validate()

        if not self.pool:
            raise SpecValidationError(
                'Cannot add ISCSI: No Pool specified')

        # Do not need to check for api_user and api_password as they
        # now default to 'admin' when setting up the gateway url. Older
        # iSCSI specs from before this change should be fine as they will
        # have been required to have an api_user and api_password set and
        # will be unaffected by the new default value.


yaml.add_representer(IscsiServiceSpec, ServiceSpec.yaml_representer)


class IngressSpec(ServiceSpec):
    def __init__(self,
                 service_type: str = 'ingress',
                 service_id: Optional[str] = None,
                 config: Optional[Dict[str, str]] = None,
                 networks: Optional[List[str]] = None,
                 placement: Optional[PlacementSpec] = None,
                 backend_service: Optional[str] = None,
                 frontend_port: Optional[int] = None,
                 ssl_cert: Optional[str] = None,
                 ssl_key: Optional[str] = None,
                 ssl_dh_param: Optional[str] = None,
                 ssl_ciphers: Optional[List[str]] = None,
                 ssl_options: Optional[List[str]] = None,
                 monitor_port: Optional[int] = None,
                 monitor_user: Optional[str] = None,
                 monitor_password: Optional[str] = None,
                 enable_stats: Optional[bool] = None,
                 keepalived_password: Optional[str] = None,
                 virtual_ip: Optional[str] = None,
                 virtual_ips_list: Optional[List[str]] = None,
                 virtual_interface_networks: Optional[List[str]] = [],
                 use_keepalived_multicast: Optional[bool] = False,
                 vrrp_interface_network: Optional[str] = None,
                 first_virtual_router_id: Optional[int] = 50,
                 unmanaged: bool = False,
                 ssl: bool = False,
                 certificate_source: Optional[str] = None,
                 custom_sans: Optional[List[str]] = None,
                 keepalive_only: bool = False,
                 enable_haproxy_protocol: bool = False,
                 extra_container_args: Optional[GeneralArgList] = None,
                 extra_entrypoint_args: Optional[GeneralArgList] = None,
                 custom_configs: Optional[List[CustomConfig]] = None,
                 health_check_interval: Optional[str] = None,
                 monitor_ssl: bool = False,
                 monitor_ssl_cert: Optional[str] = None,
                 monitor_ssl_key: Optional[str] = None,
                 monitor_cert_source: Optional[str] = MonitorCertSource.REUSE_SERVICE_CERT.value,
                 monitor_networks: Optional[List[str]] = None,
                 monitor_ip_addrs: Optional[Dict[str, str]] = None,
                 use_tcp_mode_over_rgw: bool = False,
                 haproxy_peer_communication_port: Optional[int] = None,
                 haproxy_log_target: Optional[str] = 'journald',
                 haproxy_log_level: Optional[str] = 'info',
                 ):
        assert service_type == 'ingress'

        super(IngressSpec, self).__init__(
            'ingress', service_id=service_id,
            placement=placement, config=config,
            networks=networks,
            ssl=ssl,
            certificate_source=certificate_source,
            ssl_cert=ssl_cert,
            ssl_key=ssl_key,
            custom_sans=custom_sans,
            extra_container_args=extra_container_args,
            extra_entrypoint_args=extra_entrypoint_args,
            custom_configs=custom_configs
        )
        self.backend_service = backend_service
        self.frontend_port = frontend_port
        self.ssl_dh_param = ssl_dh_param
        self.ssl_ciphers = ssl_ciphers
        self.ssl_options = ssl_options
        self.monitor_port = monitor_port
        self.monitor_user = monitor_user
        self.monitor_password = monitor_password
        self.keepalived_password = keepalived_password
        self.virtual_ip = virtual_ip
        self.virtual_ips_list = virtual_ips_list
        self.virtual_interface_networks = virtual_interface_networks or []
        self.use_keepalived_multicast = use_keepalived_multicast
        self.vrrp_interface_network = vrrp_interface_network
        self.first_virtual_router_id = first_virtual_router_id
        self.unmanaged = unmanaged
        self.ssl = ssl
        self.keepalive_only = keepalive_only
        self.enable_haproxy_protocol = enable_haproxy_protocol
        self.health_check_interval = health_check_interval.strip(
        ) if health_check_interval else None
        self.enable_stats = enable_stats
        self.monitor_ssl = monitor_ssl
        self.monitor_ssl_cert = monitor_ssl_cert
        self.monitor_ssl_key = monitor_ssl_key
        self.monitor_cert_source = monitor_cert_source
        self.monitor_networks = monitor_networks
        self.monitor_ip_addrs = monitor_ip_addrs
        self.use_tcp_mode_over_rgw = use_tcp_mode_over_rgw
        self.haproxy_peer_communication_port = haproxy_peer_communication_port
        self.haproxy_log_target = self._normalize_log_option(
            haproxy_log_target, 'journald', 'haproxy_log_target')
        self.haproxy_log_level = self._normalize_log_option(
            haproxy_log_level, 'info', 'haproxy_log_level')

    @staticmethod
    def _normalize_log_option(value: Any, default: str, field_name: str) -> str:
        # Apply the default only when the value is unset (None, or an empty or
        # whitespace-only string). A non-string value is a user error.
        if value is None:
            return default
        if not isinstance(value, str):
            raise SpecValidationError(f'{field_name} must be a string')
        return value.strip().lower() or default

    def get_port_start(self) -> List[int]:
        ports = []
        if self.frontend_port is not None:
            ports.append(cast(int, self.frontend_port))
        if self.monitor_port is not None:
            ports.append(cast(int, self.monitor_port))
        is_nfs_backend = bool(
            self.backend_service and self.backend_service.split('.')[0] == 'nfs'
        )
        if self.haproxy_peer_communication_port is not None or is_nfs_backend:
            ports.append(cast(int, self.haproxy_peer_communication_port) or 1024)
        return ports

    def get_virtual_ip(self) -> Optional[str]:
        return self.virtual_ip

    def validate(self) -> None:
        super(IngressSpec, self).validate()

        if not self.backend_service:
            raise SpecValidationError(
                'Cannot add ingress: No backend_service specified')
        if not self.keepalive_only and not self.frontend_port:
            raise SpecValidationError(
                'Cannot add ingress: No frontend_port specified')
        if not self.keepalive_only and not self.monitor_port:
            raise SpecValidationError(
                'Cannot add ingress: No monitor_port specified')
        if not self.virtual_ip and not self.virtual_ips_list:
            raise SpecValidationError(
                'Cannot add ingress: No virtual_ip provided')
        if self.virtual_ip is not None and self.virtual_ips_list is not None:
            raise SpecValidationError(
                'Cannot add ingress: Single and multiple virtual IPs specified')
        if self.health_check_interval:
            valid_units = ['s', 'm', 'h']
            m = re.search(rf"^(\d+)({'|'.join(valid_units)})$", self.health_check_interval)
            if not m:
                raise SpecValidationError(
                    f'Cannot add ingress: Invalid health_check_interval specified. '
                    f'Valid units are: {valid_units}')
        if (
            self.haproxy_peer_communication_port is not None
            and self.backend_service.split('.')[0] != 'nfs'
        ):
            raise SpecValidationError(
                'The haproxy_peer_communication_port is valid only for NFS backend.'
            )

        for port_val, fname in (
            (self.frontend_port, 'frontend_port'),
            (self.monitor_port, 'monitor_port'),
            (self.haproxy_peer_communication_port, 'haproxy_peer_communication_port'),
        ):
            if port_val is not None:
                validate_port(port_val, fname)
        validate_unique_ports(self.get_port_start())

        # validate SSL parametes
        if self.monitor_ssl:
            if not self.ssl:
                raise SpecValidationError(
                    'To enable SSL for stats, SSL must also be enabled on the frontend.'
                )
            if self.monitor_ssl_cert and bool(self.monitor_ssl_cert) != bool(self.monitor_ssl_key):
                raise SpecValidationError(
                    'To enable monitor_ssl, both monitor_ssl_cert and monitor_ssl_key '
                    'must be provided.'
                )

        verify_enum(self.haproxy_log_target, 'haproxy_log_target', ['journald', 'none'])
        verify_enum(self.haproxy_log_level, 'haproxy_log_level',
                    ['debug', 'info', 'notice', 'warning', 'err'])


yaml.add_representer(IngressSpec, ServiceSpec.yaml_representer)


class MgmtGatewaySpec(ServiceSpec):
    def __init__(self,
                 service_type: str = 'mgmt-gateway',
                 service_id: Optional[str] = None,
                 config: Optional[Dict[str, str]] = None,
                 networks: Optional[List[str]] = None,
                 placement: Optional[PlacementSpec] = None,
                 enable_auth: Optional[bool] = False,
                 port: Optional[int] = None,
                 ssl_cert: Optional[str] = None,
                 ssl_key: Optional[str] = None,
                 ssl: Optional[bool] = True,
                 certificate_source: Optional[str] = None,
                 custom_sans: Optional[List[str]] = None,
                 ssl_prefer_server_ciphers: Optional[str] = None,
                 ssl_session_tickets: Optional[str] = None,
                 ssl_session_timeout: Optional[str] = None,
                 ssl_session_cache: Optional[str] = None,
                 server_tokens: Optional[str] = None,
                 ssl_stapling: Optional[str] = None,
                 ssl_stapling_verify: Optional[str] = None,
                 ssl_protocols: Optional[List[str]] = None,
                 ssl_ciphers: Optional[List[str]] = None,
                 enable_health_check_endpoint: bool = False,
                 virtual_ip: Optional[str] = None,
                 preview_only: bool = False,
                 unmanaged: bool = False,
                 extra_container_args: Optional[GeneralArgList] = None,
                 extra_entrypoint_args: Optional[GeneralArgList] = None,
                 custom_configs: Optional[List[CustomConfig]] = None,
                 ):
        assert service_type == 'mgmt-gateway'

        super(MgmtGatewaySpec, self).__init__(
            'mgmt-gateway', service_id=service_id,
            placement=placement, config=config,
            networks=networks,
            ssl=ssl,
            ssl_cert=ssl_cert,
            ssl_key=ssl_key,
            certificate_source=certificate_source,
            custom_sans=custom_sans,
            preview_only=preview_only,
            extra_container_args=extra_container_args,
            extra_entrypoint_args=extra_entrypoint_args,
            custom_configs=custom_configs
        )
        #: Flag to enable or disable HTTPS. By default set to True.
        self.ssl = ssl
        #: Flag to enable SSO auth. Requires oauth2-proxy to be active for SSO authentication.
        self.enable_auth = enable_auth
        #: The port number on which the server will listen
        self.port = port
        #: Prefer server ciphers over client ciphers: on | off
        self.ssl_prefer_server_ciphers = ssl_prefer_server_ciphers
        #: Flag to control session tickets: on | off
        self.ssl_session_tickets = ssl_session_tickets
        #: The duration for SSL session timeout. Syntax: time (i.e: 5m)
        self.ssl_session_timeout = ssl_session_timeout
        #: Nginx SSL/TLS session cache settings: off | none | [builtin[:size]] [shared:name:size]
        self.ssl_session_cache = ssl_session_cache
        #: Flag to control server tokens in responses: on | off | build | string
        self.server_tokens = server_tokens
        #: Flag to enable or disable SSL stapling: on | off
        self.ssl_stapling = ssl_stapling
        #: Flag to control verification of SSL stapling: on | off
        self.ssl_stapling_verify = ssl_stapling_verify
        #: A list of supported SSL protocols (as supported by nginx)
        self.ssl_protocols = ssl_protocols
        #: List of supported secure SSL ciphers. Changing this list may reduce system security.
        self.ssl_ciphers = ssl_ciphers
        #: Virtual IP address used for the management gateway in a high availability setup.
        self.virtual_ip = virtual_ip
        self.enable_health_check_endpoint = enable_health_check_endpoint

    def get_port_start(self) -> List[int]:
        ports = []
        if self.port is not None:
            ports.append(cast(int, self.port))
        else:
            # same default as the nginx template (external_server.conf.j2),
            # which listens on 80 when ssl is off and 443 otherwise
            ports.append(443 if self.ssl else 80)
        return ports

    def validate(self) -> None:
        super(MgmtGatewaySpec, self).validate()
        validate_port(self.port, 'port')
        validate_ip(self.virtual_ip)
        self._validate_certificate(self.ssl_cert, "ssl_cert")
        self._validate_private_key(self.ssl_key, "ssl_key")
        self._validate_boolean_switch(self.ssl_prefer_server_ciphers, "ssl_prefer_server_ciphers")
        self._validate_boolean_switch(self.ssl_session_tickets, "ssl_session_tickets")
        self._validate_session_timeout(self.ssl_session_timeout)
        self._validate_session_cache(self.ssl_session_cache)
        self._validate_server_tokens(self.server_tokens)
        self._validate_boolean_switch(self.ssl_stapling, "ssl_stapling")
        self._validate_boolean_switch(self.ssl_stapling_verify, "ssl_stapling_verify")
        self._validate_ssl_protocols(self.ssl_protocols)

    def _validate_certificate(self, cert: Optional[str], name: str) -> None:
        if cert is not None and not isinstance(cert, str):
            raise SpecValidationError(f"Invalid {name}. Must be a string.")

    def _validate_private_key(self, key: Optional[str], name: str) -> None:
        if key is not None and not isinstance(key, str):
            raise SpecValidationError(f"Invalid {name}. Must be a string.")

    def _validate_boolean_switch(self, value: Optional[str], name: str) -> None:
        if value is not None and value not in ['on', 'off']:
            raise SpecValidationError(f"Invalid {name}: {value}. Supported values: on | off.")

    def _validate_session_timeout(self, timeout: Optional[str]) -> None:
        if timeout is not None and not re.match(r'^\d+[smhd]$', timeout):
            raise SpecValidationError(f"Invalid SSL Session Timeout: {timeout}. \
            Value must be a number followed by 's', 'm', 'h', or 'd'.")

    def _validate_session_cache(self, cache: Optional[str]) -> None:
        valid_caches = ['none', 'off', 'builtin', 'shared']
        if cache is not None and not any(cache.startswith(vc) for vc in valid_caches):
            raise SpecValidationError(f"Invalid SSL Session Cache: {cache}. Supported values are: \
            off | none | [builtin[:size]] [shared:name:size]")

    def _validate_server_tokens(self, tokens: Optional[str]) -> None:
        if tokens is not None and tokens not in ['on', 'off', 'build', 'string']:
            raise SpecValidationError(f"Invalid Server Tokens: {tokens}. Must be one of \
            ['on', 'off', 'build', 'version'].")

    def _validate_ssl_protocols(self, protocols: Optional[List[str]]) -> None:
        if protocols is None:
            return
        valid_protocols = ['TLSv1.2', 'TLSv1.3']
        for protocol in protocols:
            if protocol not in valid_protocols:
                raise SpecValidationError(f"Invalid SSL Protocol: {protocol}. \
                Must be one of {valid_protocols}.")


yaml.add_representer(MgmtGatewaySpec, ServiceSpec.yaml_representer)


class OAuth2ProxySpec(ServiceSpec):
    def __init__(self,
                 service_type: str = 'oauth2-proxy',
                 service_id: Optional[str] = None,
                 config: Optional[Dict[str, str]] = None,
                 networks: Optional[List[str]] = None,
                 placement: Optional[PlacementSpec] = None,
                 https_address: Optional[str] = None,
                 provider_display_name: Optional[str] = None,
                 client_id: Optional[str] = None,
                 client_secret: Optional[str] = None,
                 oidc_issuer_url: Optional[str] = None,
                 redirect_url: Optional[str] = None,
                 scope: Optional[str] = None,
                 cookie_secret: Optional[str] = None,
                 ssl_cert: Optional[str] = None,
                 ssl_key: Optional[str] = None,
                 ssl: Optional[bool] = True,
                 certificate_source: Optional[str] = None,
                 custom_sans: Optional[List[str]] = None,
                 email_domains: Optional[List[str]] = None,
                 allowlist_domains: Optional[List[str]] = None,
                 ssl_insecure_skip_verify: Optional[bool] = False,
                 unmanaged: bool = False,
                 extra_container_args: Optional[GeneralArgList] = None,
                 extra_entrypoint_args: Optional[GeneralArgList] = None,
                 custom_configs: Optional[List[CustomConfig]] = None,
                 ):
        assert service_type == 'oauth2-proxy'

        super(OAuth2ProxySpec, self).__init__(
            'oauth2-proxy', service_id=service_id,
            placement=placement, config=config,
            networks=networks,
            ssl=ssl,
            certificate_source=certificate_source,
            ssl_cert=ssl_cert,
            ssl_key=ssl_key,
            custom_sans=custom_sans,
            extra_container_args=extra_container_args,
            extra_entrypoint_args=extra_entrypoint_args,
            custom_configs=custom_configs
        )
        #: The address for HTTPS connections, formatted as 'host:port'.
        self.https_address = https_address
        #: The display name for the identity provider (IDP) in the UI.
        self.provider_display_name = provider_display_name
        #: The client ID for authenticating with the identity provider.
        self.client_id = client_id
        #: The client secret for authenticating with the identity provider.
        self.client_secret = client_secret
        #: The URL of the OpenID Connect (OIDC) issuer.
        self.oidc_issuer_url = oidc_issuer_url
        #: The URL oauth2-proxy will redirect to after a successful login. If not provided
        # cephadm will calculate automatically the value of this url.
        self.redirect_url = redirect_url
        #: OAuth scope specification.
        # Default list of scopes will be used in case no scope is configured.
        self.scope = scope
        #: The secret key used for signing cookies. Its length must be 16,
        # 24, or 32 bytes to create an AES cipher.
        self.cookie_secret = cookie_secret or self.generate_random_secret()
        #: List of allowed email domains.
        self.email_domains = email_domains
        #: List of allowed domains for safe redirection after login or logout,
        # preventing unauthorized redirects.
        self.allowlist_domains = allowlist_domains
        #: Skip TLS verification for the OIDC provider. Use only in non-production environments.
        self.ssl_insecure_skip_verify = ssl_insecure_skip_verify
        self.unmanaged = unmanaged

    def generate_random_secret(self) -> str:
        import base64
        random_bytes = os.urandom(32)
        base64_secret = base64.urlsafe_b64encode(random_bytes).decode('utf-8')
        return base64_secret

    def get_port_start(self) -> List[int]:
        ports = [4180]
        return ports

    def validate(self) -> None:
        super(OAuth2ProxySpec, self).validate()

        required_values = {
            'provider_display_name': self.provider_display_name,
            'oidc_issuer_url': self.oidc_issuer_url,
            'client_id': self.client_id,
            'client_secret': self.client_secret,
        }
        missing_required_fields = [
            field for field, value in required_values.items()
            if value is None or (isinstance(value, str) and not value.strip())
        ]
        if missing_required_fields:
            raise SpecValidationError(
                'Missing required fields for oauth2-proxy: '
                + ', '.join(missing_required_fields)
                + '.'
            )
        verify_non_empty_string(self.provider_display_name, "provider_display_name")
        verify_non_empty_string(self.client_id, "client_id")
        verify_non_empty_string(self.client_secret, "client_secret")

        self._validate_cookie_secret(self.cookie_secret)
        self._validate_url(self.oidc_issuer_url, "oidc_issuer_url")
        if self.redirect_url is not None:
            self._validate_url(self.redirect_url, "redirect_url")
        if self.scope is not None:
            verify_non_empty_string(self.scope, "scope")
        if self.email_domains is not None:
            self._validate_domain_name(self.email_domains, "email_domains")
        if self.https_address is not None:
            self._validate_https_address(self.https_address)

    def _validate_url(self, url: Optional[str], field_name: str) -> None:
        from urllib.parse import urlparse
        try:
            result = urlparse(url)
        except Exception as e:
            raise SpecValidationError(f"Invalid {field_name}: {e}. Must be a valid URL.")
        else:
            if not all([result.scheme, result.netloc]):
                raise SpecValidationError(f"Error parsing {field_name} field: Must be a valid URL.")

    def _validate_domain_name(self, domains: Optional[List[str]], field_name: str) -> None:
        from urllib.parse import urlparse
        for domain in (domains or []):
            try:
                result = urlparse(f"http://{domain}")
            except Exception as e:
                raise SpecValidationError(
                    f"Invalid {field_name}: {e}. Must be a valid domain name."
                )
            else:
                if result.netloc != domain:
                    raise SpecValidationError(
                        f"Invalid {field_name}: '{domain}' is not a valid domain name. "
                        f"Must be a valid domain (e.g., 'domain.test')."
                    )

    def _validate_https_address(self, https_address: Optional[str]) -> None:
        from urllib.parse import urlparse
        result = urlparse(f'http://{https_address}')
        # Check if netloc contains a valid IP or hostname and a port
        if not result.netloc or ':' not in result.netloc:
            raise SpecValidationError("Invalid https_address: Valid format [IP|hostname]:port.")
        # Split netloc into hostname and port
        hostname, port = result.netloc.rsplit(':', 1)
        # Validate port
        if not port.isdigit() or not (0 <= int(port) <= 65535):
            raise SpecValidationError("Invalid https_address: Port must be between 0 and 65535.")

    def _validate_cookie_secret(self, cookie_secret: Optional[str]) -> None:
        if cookie_secret is None:
            return
        if not isinstance(cookie_secret, str):
            raise SpecValidationError("Invalid cookie_secret: Must be a non-empty string.")

        import base64
        import binascii
        try:
            # Try decoding the cookie_secret as base64
            decoded_secret = base64.urlsafe_b64decode(cookie_secret)
            length = len(decoded_secret)
        except binascii.Error:
            # If decoding fails, consider it as a plain string
            length = len(cookie_secret.encode('utf-8'))

        if length not in [16, 24, 32]:
            raise SpecValidationError(f"cookie_secret is {length} bytes "
                                      "but must be 16, 24, or 32 bytes to create an AES cipher.")


yaml.add_representer(OAuth2ProxySpec, ServiceSpec.yaml_representer)


class InitContainerSpec(object):
    """An init container is not a service that lives on its own, but rather
    is used to run and exit prior to a service container starting in order
    to help initialize some aspect of the container environment.
    For example: a command to pre-populate a DB file with expected values
    before the server starts.
    """

    _basic_fields = [
        'image',
        'entrypoint',
        'volume_mounts',
        'envs',
        'privileged',
    ]
    _fields = _basic_fields + ['entrypoint_args']

    def __init__(
        self,
        image: Optional[str] = None,
        entrypoint: Optional[str] = None,
        entrypoint_args: Optional[GeneralArgList] = None,
        volume_mounts: Optional[Dict[str, str]] = None,
        envs: Optional[List[str]] = None,
        privileged: Optional[bool] = None,
    ):
        self.image = image
        self.entrypoint = entrypoint
        self.entrypoint_args: Optional[ArgumentList] = None
        if entrypoint_args:
            self.entrypoint_args = ArgumentSpec.from_general_args(
                entrypoint_args
            )
        self.volume_mounts = volume_mounts
        self.envs = envs
        self.privileged = privileged
        self.validate()

    def validate(self) -> None:
        if all(getattr(self, key) is None for key in self._fields):
            raise SpecValidationError(
                'At least one parameter must be set (no values were specified)'
            )

    def to_json(self, flatten_args: bool = False) -> Dict[str, Any]:
        data: Dict[str, Any] = {}
        for key in self._basic_fields:
            value = getattr(self, key, None)
            if value is not None:
                data[key] = value
        if self.entrypoint_args and flatten_args:
            data['entrypoint_args'] = sum(
                (ea.to_args() for ea in self.entrypoint_args), []
            )
        elif self.entrypoint_args:
            data['entrypoint_args'] = ArgumentSpec.map_json(
                self.entrypoint_args
            )
        return data

    def __repr__(self) -> str:
        vals = ((key, getattr(self, key)) for key in self._fields)
        contents = ", ".join(f'{key}={val!r}' for key, val in vals if val)
        return f'InitContainerSpec({contents})'

    @classmethod
    def from_json(cls, data: Dict[str, Any]) -> 'InitContainerSpec':
        return cls(
            image=data.get('image'),
            entrypoint=data.get('entrypoint'),
            entrypoint_args=data.get('entrypoint_args'),
            volume_mounts=data.get('volume_mounts'),
            envs=data.get('envs'),
            privileged=data.get('privileged'),
        )

    @classmethod
    def import_values(
        cls, values: List[Union['InitContainerSpec', Dict[str, Any]]]
    ) -> List['InitContainerSpec']:
        out: List[InitContainerSpec] = []
        for value in values:
            if isinstance(value, dict):
                out.append(cls.from_json(value))
            elif isinstance(value, cls):
                out.append(value)
            elif hasattr(value, 'to_json'):
                # This is a workaround for silly ceph mgr object/type identity
                # mismatches due to multiple python interpreters in use.
                out.append(cls.from_json(value.to_json()))
            else:
                raise SpecValidationError(
                    f"Unknown type for InitContainerSpec: {type(value)}"
                )
        return out


class CustomContainerSpec(ServiceSpec):
    def __init__(self,
                 service_type: str = 'container',
                 service_id: Optional[str] = None,
                 config: Optional[Dict[str, str]] = None,
                 networks: Optional[List[str]] = None,
                 placement: Optional[PlacementSpec] = None,
                 unmanaged: bool = False,
                 preview_only: bool = False,
                 image: Optional[str] = None,
                 entrypoint: Optional[str] = None,
                 uid: Optional[int] = None,
                 gid: Optional[int] = None,
                 volume_mounts: Optional[Dict[str, str]] = {},
                 # args are for the container runtime, not entrypoint
                 args: Optional[GeneralArgList] = [],
                 envs: Optional[List[str]] = [],
                 privileged: Optional[bool] = False,
                 bind_mounts: Optional[List[List[str]]] = None,
                 ports: Optional[List[int]] = [],
                 dirs: Optional[List[str]] = [],
                 files: Optional[Dict[str, Any]] = {},
                 extra_container_args: Optional[GeneralArgList] = None,
                 extra_entrypoint_args: Optional[GeneralArgList] = None,
                 custom_configs: Optional[List[CustomConfig]] = None,
                 init_containers: Optional[List[Union['InitContainerSpec', Dict[str, Any]]]] = None,
                 ):
        assert service_type == 'container'
        assert service_id is not None
        assert image is not None

        super(CustomContainerSpec, self).__init__(
            service_type, service_id,
            placement=placement, unmanaged=unmanaged,
            preview_only=preview_only, config=config,
            networks=networks, extra_container_args=extra_container_args,
            extra_entrypoint_args=extra_entrypoint_args,
            custom_configs=custom_configs)

        self.image = image
        self.entrypoint = entrypoint
        self.uid = uid
        self.gid = gid
        self.volume_mounts = volume_mounts
        self.args = args
        self.envs = envs
        self.privileged = privileged
        self.bind_mounts = bind_mounts
        self.ports = ports
        self.dirs = dirs
        self.files = files
        self.init_containers: Optional[List['InitContainerSpec']] = None
        if init_containers:
            self.init_containers = InitContainerSpec.import_values(
                init_containers
            )

    def config_json(self) -> Dict[str, Any]:
        """
        Helper function to get the value of the `--config-json` cephadm
        command line option. It will contain all specification properties
        that haven't a `None` value. Such properties will get default
        values in cephadm.
        :return: Returns a dictionary containing all specification
            properties.
        """
        config_json = {}
        for prop in ['image', 'entrypoint', 'uid', 'gid', 'args',
                     'envs', 'volume_mounts', 'privileged',
                     'bind_mounts', 'ports', 'dirs', 'files']:
            value = getattr(self, prop)
            if value is not None:
                config_json[prop] = value
        return config_json

    def validate(self) -> None:
        super(CustomContainerSpec, self).validate()

        if self.args and self.extra_container_args:
            raise SpecValidationError(
                '"args" and "extra_container_args" are mutually exclusive '
                '(and both serve the same purpose)')

        if self.files and self.custom_configs:
            raise SpecValidationError(
                '"files" and "custom_configs" are mutually exclusive '
                '(and both serve the same purpose)')

    # use quotes for OrderedDict, getting this to work across py 3.6, 3.7
    # and 3.7+ is suprisingly difficult
    def to_json(self) -> "OrderedDict[str, Any]":
        data = super().to_json()
        ics = data.get('spec', {}).get('init_containers')
        if ics:
            data['spec']['init_containers'] = [ic.to_json() for ic in ics]
        return data

    def get_port_start(self) -> List[int]:
        return list(self.ports) if self.ports else []


yaml.add_representer(CustomContainerSpec, ServiceSpec.yaml_representer)


class MonitoringSpec(ServiceSpec):
    def __init__(self,
                 service_type: str,
                 service_id: Optional[str] = None,
                 config: Optional[Dict[str, str]] = None,
                 certificate_source: Optional[str] = None,
                 ssl: Optional[bool] = True,
                 networks: Optional[List[str]] = None,
                 placement: Optional[PlacementSpec] = None,
                 unmanaged: bool = False,
                 preview_only: bool = False,
                 port: Optional[int] = None,
                 targets: Optional[List[str]] = None,
                 remote_write_url: Optional[str] = None,
                 remote_write_allowed_metrics: Optional[str] = None,
                 extra_container_args: Optional[GeneralArgList] = None,
                 extra_entrypoint_args: Optional[GeneralArgList] = None,
                 custom_configs: Optional[List[CustomConfig]] = None,
                 ):
        assert service_type in ['grafana', 'node-exporter', 'prometheus', 'alertmanager',
                                'loki', 'alloy', 'promtail', 'pushgateway']

        super(MonitoringSpec, self).__init__(
            service_type, service_id,
            placement=placement, unmanaged=unmanaged,
            ssl=ssl, certificate_source=certificate_source,
            preview_only=preview_only, config=config,
            networks=networks, extra_container_args=extra_container_args,
            extra_entrypoint_args=extra_entrypoint_args,
            custom_configs=custom_configs, targets=targets,
            remote_write_url=remote_write_url,
            remote_write_allowed_metrics=remote_write_allowed_metrics)

        self.service_type = service_type
        self.port = port

    def get_port_start(self) -> List[int]:
        return [self.get_port()]

    def get_port(self) -> int:
        if self.port:
            return self.port
        else:
            return {'prometheus': 9095,
                    'node-exporter': 9100,
                    'alertmanager': 9093,
                    'grafana': 3000,
                    'loki': 3100,
                    'alloy': 9080,
                    'promtail': 9080,
                    'pushgateway': 9091}[self.service_type]


yaml.add_representer(MonitoringSpec, ServiceSpec.yaml_representer)


class AlertManagerSpec(MonitoringSpec):
    def __init__(self,
                 service_type: str = 'alertmanager',
                 service_id: Optional[str] = None,
                 certificate_source: Optional[str] = None,
                 ssl: Optional[bool] = True,
                 placement: Optional[PlacementSpec] = None,
                 unmanaged: bool = False,
                 preview_only: bool = False,
                 user_data: Optional[Dict[str, Any]] = None,
                 config: Optional[Dict[str, str]] = None,
                 networks: Optional[List[str]] = None,
                 only_bind_port_on_networks: bool = False,
                 port: Optional[int] = None,
                 secure: bool = False,
                 extra_container_args: Optional[GeneralArgList] = None,
                 extra_entrypoint_args: Optional[GeneralArgList] = None,
                 custom_configs: Optional[List[CustomConfig]] = None,
                 ):
        assert service_type == 'alertmanager'
        super(AlertManagerSpec, self).__init__(
            'alertmanager', service_id=service_id,
            placement=placement, unmanaged=unmanaged,
            ssl=ssl, certificate_source=certificate_source,
            preview_only=preview_only, config=config, networks=networks, port=port,
            extra_container_args=extra_container_args, extra_entrypoint_args=extra_entrypoint_args,
            custom_configs=custom_configs)

        # Custom configuration.
        #
        # Example:
        # service_type: alertmanager
        # service_id: xyz
        # user_data:
        #   webhook_urls:
        #   - "https://foo"
        #   - "https://bar"
        #
        # Documentation:
        # webhook_urls - A list of additional URL's that are
        #                added to the default receivers'
        #                <webhook_configs> configuration.
        self.user_data = user_data or {}
        self.secure = secure
        self.only_bind_port_on_networks = only_bind_port_on_networks

    def get_port_start(self) -> List[int]:
        return [self.get_port(), 9094]

    def validate(self) -> None:
        super(AlertManagerSpec, self).validate()

        if self.port == 9094:
            raise SpecValidationError(
                'Port 9094 is reserved for AlertManager cluster listen address')


yaml.add_representer(AlertManagerSpec, ServiceSpec.yaml_representer)


class GrafanaSpec(MonitoringSpec):
    def __init__(self,
                 service_type: str = 'grafana',
                 service_id: Optional[str] = None,
                 certificate_source: Optional[str] = None,
                 ssl: Optional[bool] = True,
                 placement: Optional[PlacementSpec] = None,
                 unmanaged: bool = False,
                 preview_only: bool = False,
                 config: Optional[Dict[str, str]] = None,
                 networks: Optional[List[str]] = None,
                 only_bind_port_on_networks: bool = False,
                 port: Optional[int] = None,
                 protocol: Optional[str] = 'https',
                 initial_admin_password: Optional[str] = None,
                 anonymous_access: bool = True,
                 extra_container_args: Optional[GeneralArgList] = None,
                 extra_entrypoint_args: Optional[GeneralArgList] = None,
                 custom_configs: Optional[List[CustomConfig]] = None,
                 ):
        assert service_type == 'grafana'
        super(GrafanaSpec, self).__init__(
            'grafana', service_id=service_id,
            ssl=ssl, certificate_source=certificate_source,
            placement=placement, unmanaged=unmanaged,
            preview_only=preview_only, config=config, networks=networks, port=port,
            extra_container_args=extra_container_args, extra_entrypoint_args=extra_entrypoint_args,
            custom_configs=custom_configs)

        self.initial_admin_password = initial_admin_password
        self.anonymous_access = anonymous_access
        self.protocol = protocol

        # whether ports daemons for this service bind to should
        # bind to only the networks listed in networks param, or
        # to all networks. Defaults to false which is saying to bind
        # on all networks.
        self.only_bind_port_on_networks = only_bind_port_on_networks

    def validate(self) -> None:
        super(GrafanaSpec, self).validate()
        if self.protocol not in ['http', 'https']:
            err_msg = f"Invalid protocol '{self.protocol}'. Valid values are: 'http', 'https'."
            raise SpecValidationError(err_msg)

        if not self.anonymous_access and not self.initial_admin_password:
            err_msg = ('Either initial_admin_password must be set or anonymous_access '
                       'must be set to true. Otherwise the grafana dashboard will '
                       'be inaccessible.')
            raise SpecValidationError(err_msg)

    def to_json(self) -> "OrderedDict[str, Any]":
        json_dict = super(GrafanaSpec, self).to_json()
        if not self.anonymous_access:
            # This field was added as a boolean that defaults
            # to True, which makes it get dropped when the user
            # sets it to False and it is converted to json. This means
            # the in memory version of the spec will have the option set
            # correctly, but the persistent version we store in the config-key
            # store will always drop this option. It's already been backported to
            # some release versions, or we'd probably just rename it to
            # no_anonymous_access and default it to False. This block is to
            # handle this option specially and in the future, we should avoid
            # boolean fields that default to True.
            if 'spec' not in json_dict:
                json_dict['spec'] = {}
            json_dict['spec']['anonymous_access'] = False
        return json_dict


yaml.add_representer(GrafanaSpec, ServiceSpec.yaml_representer)


class PrometheusSpec(MonitoringSpec):
    def __init__(self,
                 service_type: str = 'prometheus',
                 service_id: Optional[str] = None,
                 certificate_source: Optional[str] = None,
                 ssl: Optional[bool] = True,
                 placement: Optional[PlacementSpec] = None,
                 unmanaged: bool = False,
                 preview_only: bool = False,
                 config: Optional[Dict[str, str]] = None,
                 networks: Optional[List[str]] = None,
                 only_bind_port_on_networks: bool = False,
                 port: Optional[int] = None,
                 retention_time: Optional[str] = None,
                 retention_size: Optional[str] = None,
                 targets: Optional[List[str]] = None,
                 remote_write_url: Optional[str] = None,
                 remote_write_allowed_metrics: Optional[str] = None,
                 extra_container_args: Optional[GeneralArgList] = None,
                 extra_entrypoint_args: Optional[GeneralArgList] = None,
                 custom_configs: Optional[List[CustomConfig]] = None,
                 ):
        assert service_type == 'prometheus'
        super(PrometheusSpec, self).__init__(
            'prometheus', service_id=service_id,
            placement=placement, unmanaged=unmanaged,
            ssl=ssl, certificate_source=certificate_source,
            preview_only=preview_only, config=config, networks=networks, port=port, targets=targets,
            extra_container_args=extra_container_args, extra_entrypoint_args=extra_entrypoint_args,
            custom_configs=custom_configs, remote_write_url=remote_write_url,
            remote_write_allowed_metrics=remote_write_allowed_metrics)

        self.retention_time = retention_time.strip() if retention_time else None
        self.retention_size = retention_size.strip() if retention_size else None
        self.only_bind_port_on_networks = only_bind_port_on_networks

    def validate(self) -> None:
        super(PrometheusSpec, self).validate()

        if self.retention_time:
            valid_units = ['y', 'w', 'd', 'h', 'm', 's']
            m = re.search(rf"^(\d+)({'|'.join(valid_units)})$", self.retention_time)
            if not m:
                units = ', '.join(valid_units)
                raise SpecValidationError(f"Invalid retention time. Valid units are: {units}")
        if self.retention_size:
            valid_units = ['B', 'KB', 'MB', 'GB', 'TB', 'PB', 'EB']
            m = re.search(rf"^(\d+)({'|'.join(valid_units)})$", self.retention_size)
            if not m:
                units = ', '.join(valid_units)
                raise SpecValidationError(f"Invalid retention size. Valid units are: {units}")


yaml.add_representer(PrometheusSpec, ServiceSpec.yaml_representer)


class SNMPGatewaySpec(ServiceSpec):
    class SNMPVersion(str, enum.Enum):
        V2c = 'V2c'
        V3 = 'V3'

        def to_json(self) -> str:
            return self.value

    class SNMPAuthType(str, enum.Enum):
        MD5 = 'MD5'
        SHA = 'SHA'

        def to_json(self) -> str:
            return self.value

    class SNMPPrivacyType(str, enum.Enum):
        DES = 'DES'
        AES = 'AES'

        def to_json(self) -> str:
            return self.value

    valid_destination_types = [
        'Name:Port',
        'IPv4:Port'
    ]

    def __init__(self,
                 service_type: str = 'snmp-gateway',
                 snmp_version: Optional[SNMPVersion] = None,
                 snmp_destination: str = '',
                 credentials: Dict[str, str] = {},
                 engine_id: Optional[str] = None,
                 auth_protocol: Optional[SNMPAuthType] = None,
                 privacy_protocol: Optional[SNMPPrivacyType] = None,
                 placement: Optional[PlacementSpec] = None,
                 unmanaged: bool = False,
                 preview_only: bool = False,
                 port: Optional[int] = None,
                 extra_container_args: Optional[GeneralArgList] = None,
                 extra_entrypoint_args: Optional[GeneralArgList] = None,
                 custom_configs: Optional[List[CustomConfig]] = None,
                 ):
        assert service_type == 'snmp-gateway'

        super(SNMPGatewaySpec, self).__init__(
            service_type,
            placement=placement,
            unmanaged=unmanaged,
            preview_only=preview_only,
            extra_container_args=extra_container_args,
            extra_entrypoint_args=extra_entrypoint_args,
            custom_configs=custom_configs)

        self.service_type = service_type
        self.snmp_version = snmp_version
        self.snmp_destination = snmp_destination
        self.port = port
        self.credentials = credentials
        self.engine_id = engine_id
        self.auth_protocol = auth_protocol
        self.privacy_protocol = privacy_protocol

    @classmethod
    def _from_json_impl(cls, json_spec: dict) -> 'SNMPGatewaySpec':

        cpy = json_spec.copy()
        types = [
            ('snmp_version', SNMPGatewaySpec.SNMPVersion),
            ('auth_protocol', SNMPGatewaySpec.SNMPAuthType),
            ('privacy_protocol', SNMPGatewaySpec.SNMPPrivacyType),
        ]
        for d in cpy, cpy.get('spec', {}):
            for key, enum_cls in types:
                try:
                    if key in d:
                        d[key] = enum_cls(d[key])
                except ValueError:
                    raise SpecValidationError(f'{key} unsupported. Must be one of '
                                              f'{", ".join(enum_cls)}')
        return super(SNMPGatewaySpec, cls)._from_json_impl(cpy)

    @property
    def ports(self) -> List[int]:
        return [self.port or 9464]

    def get_port_start(self) -> List[int]:
        return self.ports

    def validate(self) -> None:
        super(SNMPGatewaySpec, self).validate()

        if not self.credentials:
            raise SpecValidationError(
                'Missing authentication information (credentials). '
                'SNMP V2c and V3 require credential information'
            )
        elif not self.snmp_version:
            raise SpecValidationError(
                'Missing SNMP version (snmp_version)'
            )

        creds_requirement = {
            'V2c': ['snmp_community'],
            'V3': ['snmp_v3_auth_username', 'snmp_v3_auth_password']
        }
        if self.privacy_protocol:
            creds_requirement['V3'].append('snmp_v3_priv_password')

        missing = [parm for parm in creds_requirement[self.snmp_version]
                   if parm not in self.credentials]
        # check that credentials are correct for the version
        if missing:
            raise SpecValidationError(
                f'SNMP {self.snmp_version} credentials are incomplete. Missing {", ".join(missing)}'
            )

        if self.engine_id:
            if 10 <= len(self.engine_id) <= 64 and \
               is_hex(self.engine_id) and \
               len(self.engine_id) % 2 == 0:
                pass
            else:
                raise SpecValidationError(
                    'engine_id must be a string containing 10-64 hex characters. '
                    'Its length must be divisible by 2'
                )

        else:
            if self.snmp_version == 'V3':
                raise SpecValidationError(
                    'Must provide an engine_id for SNMP V3 notifications'
                )

        if not self.snmp_destination:
            raise SpecValidationError(
                'SNMP destination (snmp_destination) must be provided'
            )
        else:
            valid, description = valid_addr(self.snmp_destination)
            if not valid:
                raise SpecValidationError(
                    f'SNMP destination (snmp_destination) is invalid: {description}'
                )
            if description not in self.valid_destination_types:
                raise SpecValidationError(
                    f'SNMP destination (snmp_destination) type ({description}) is invalid. '
                    f'Must be either: {", ".join(sorted(self.valid_destination_types))}'
                )


yaml.add_representer(SNMPGatewaySpec, ServiceSpec.yaml_representer)


class MDSSpec(ServiceSpec):
    def __init__(self,
                 service_type: str = 'mds',
                 service_id: Optional[str] = None,
                 placement: Optional[PlacementSpec] = None,
                 config: Optional[Dict[str, str]] = None,
                 unmanaged: bool = False,
                 preview_only: bool = False,
                 extra_container_args: Optional[GeneralArgList] = None,
                 extra_entrypoint_args: Optional[GeneralArgList] = None,
                 custom_configs: Optional[List[CustomConfig]] = None,
                 ):
        assert service_type == 'mds'
        super(MDSSpec, self).__init__('mds', service_id=service_id,
                                      placement=placement,
                                      config=config,
                                      unmanaged=unmanaged,
                                      preview_only=preview_only,
                                      extra_container_args=extra_container_args,
                                      extra_entrypoint_args=extra_entrypoint_args,
                                      custom_configs=custom_configs)

    def validate(self) -> None:
        super(MDSSpec, self).validate()

        if str(self.service_id)[0].isdigit():
            raise SpecValidationError('MDS service id cannot start with a numeric digit')


yaml.add_representer(MDSSpec, ServiceSpec.yaml_representer)


class MONSpec(ServiceSpec):
    def __init__(self,
                 service_type: str,
                 service_id: Optional[str] = None,
                 placement: Optional[PlacementSpec] = None,
                 count: Optional[int] = None,
                 config: Optional[Dict[str, str]] = None,
                 unmanaged: bool = False,
                 preview_only: bool = False,
                 networks: Optional[List[str]] = None,
                 extra_container_args: Optional[GeneralArgList] = None,
                 extra_entrypoint_args: Optional[GeneralArgList] = None,
                 custom_configs: Optional[List[CustomConfig]] = None,
                 crush_locations: Optional[Dict[str, List[str]]] = None,
                 ):
        assert service_type == 'mon'
        super(MONSpec, self).__init__('mon', service_id=service_id,
                                      placement=placement,
                                      count=count,
                                      config=config,
                                      unmanaged=unmanaged,
                                      preview_only=preview_only,
                                      networks=networks,
                                      extra_container_args=extra_container_args,
                                      extra_entrypoint_args=extra_entrypoint_args,
                                      custom_configs=custom_configs)

        self.crush_locations = crush_locations
        self.validate()

    def validate(self) -> None:
        if self.crush_locations:
            for host, crush_locs in self.crush_locations.items():
                try:
                    assert_valid_host(host)
                except SpecValidationError as e:
                    err_str = f'Invalid hostname found in spec crush locations: {e}'
                    raise SpecValidationError(err_str)
                for cloc in crush_locs:
                    if '=' not in cloc or len(cloc.split('=')) != 2:
                        err_str = ('Crush locations must be of form <bucket>=<location>. '
                                   f'Found crush location: {cloc}')
                        raise SpecValidationError(err_str)


yaml.add_representer(MONSpec, ServiceSpec.yaml_representer)


class TracingSpec(ServiceSpec):
    SERVICE_TYPES = ['elasticsearch', 'jaeger-collector', 'jaeger-query', 'jaeger-agent']

    def __init__(self,
                 service_type: str,
                 es_nodes: Optional[str] = None,
                 without_query: bool = False,
                 service_id: Optional[str] = None,
                 config: Optional[Dict[str, str]] = None,
                 networks: Optional[List[str]] = None,
                 placement: Optional[PlacementSpec] = None,
                 unmanaged: bool = False,
                 preview_only: bool = False
                 ):
        assert service_type in TracingSpec.SERVICE_TYPES + ['jaeger-tracing']

        super(TracingSpec, self).__init__(
            service_type, service_id,
            placement=placement, unmanaged=unmanaged,
            preview_only=preview_only, config=config,
            networks=networks)
        self.without_query = without_query
        self.es_nodes = es_nodes

    def get_port_start(self) -> List[int]:
        return [self.get_port()]

    def get_port(self) -> int:
        return {'elasticsearch': 9200,
                'jaeger-agent': 6799,
                'jaeger-collector': 14250,
                'jaeger-query': 16686}[self.service_type]

    def get_tracing_specs(self) -> List[ServiceSpec]:
        assert self.service_type == 'jaeger-tracing'
        specs: List[ServiceSpec] = []
        daemons: Dict[str, Optional[PlacementSpec]] = {
            daemon: None for daemon in TracingSpec.SERVICE_TYPES}

        if self.es_nodes:
            del daemons['elasticsearch']
        if self.without_query:
            del daemons['jaeger-query']
        if self.placement:
            daemons.update({'jaeger-collector': self.placement})

        for daemon, daemon_placement in daemons.items():
            specs.append(TracingSpec(service_type=daemon,
                                     es_nodes=self.es_nodes,
                                     placement=daemon_placement,
                                     unmanaged=self.unmanaged,
                                     config=self.config,
                                     networks=self.networks,
                                     preview_only=self.preview_only
                                     ))
        return specs


yaml.add_representer(TracingSpec, ServiceSpec.yaml_representer)


class TunedProfileSpec():
    def __init__(self,
                 profile_name: str,
                 placement: Optional[PlacementSpec] = None,
                 settings: Optional[Dict[str, str]] = None,
                 ):
        self.profile_name = profile_name
        self.placement = placement or PlacementSpec(host_pattern='*')
        self.settings = settings or {}
        self._last_updated: str = ''

    @classmethod
    def from_json(cls, spec: Dict[str, Any]) -> 'TunedProfileSpec':
        data = {}
        if 'profile_name' not in spec:
            raise SpecValidationError('Tuned profile spec must include "profile_name" field')
        data['profile_name'] = spec['profile_name']
        verify_non_empty_string(data['profile_name'], "profile_name")
        if 'placement' in spec:
            data['placement'] = PlacementSpec.from_json(spec['placement'])
        if 'settings' in spec:
            data['settings'] = spec['settings']
        return cls(**data)

    def to_json(self) -> Dict[str, Any]:
        res: Dict[str, Any] = {}
        res['profile_name'] = self.profile_name
        res['placement'] = self.placement.to_json()
        res['settings'] = self.settings
        return res

    def __eq__(self, other: Any) -> bool:
        if isinstance(other, TunedProfileSpec):
            if (
                self.placement == other.placement
                and self.profile_name == other.profile_name
                and self.settings == other.settings
            ):
                return True
            return False
        return NotImplemented

    def __repr__(self) -> str:
        return f'TunedProfile({self.profile_name})'

    def copy(self) -> 'TunedProfileSpec':
        # for making deep copies so you can edit the settings in one without affecting the other
        # mostly for testing purposes
        return TunedProfileSpec(self.profile_name, self.placement, self.settings.copy())


class CephExporterSpec(ServiceSpec):
    def __init__(self,
                 service_type: str = 'ceph-exporter',
                 sock_dir: Optional[str] = None,
                 addrs: str = '',
                 port: Optional[int] = None,
                 prio_limit: Optional[int] = 5,
                 stats_period: Optional[int] = 5,
                 placement: Optional[PlacementSpec] = None,
                 certificate_source: Optional[str] = None,
                 ssl: Optional[bool] = True,
                 unmanaged: bool = False,
                 preview_only: bool = False,
                 extra_container_args: Optional[GeneralArgList] = None,
                 extra_entrypoint_args: Optional[GeneralArgList] = None,
                 ):
        assert service_type == 'ceph-exporter'

        super(CephExporterSpec, self).__init__(
            service_type,
            ssl=ssl,
            certificate_source=certificate_source,
            placement=placement,
            unmanaged=unmanaged,
            preview_only=preview_only,
            extra_container_args=extra_container_args,
            extra_entrypoint_args=extra_entrypoint_args)

        self.service_type = service_type
        self.sock_dir = None
        self.addrs = addrs
        self.port = port
        self.prio_limit = prio_limit
        self.stats_period = stats_period

    def get_port_start(self) -> List[int]:
        return [self.port or 9926]

    def validate(self) -> None:
        super(CephExporterSpec, self).validate()

        if self.sock_dir and self.sock_dir != '/var/run/ceph/':
            raise SpecValidationError(
                'sock_dir setting is deprecated and must be either unset or set to /var/run/ceph/'
            )

        if not isinstance(self.prio_limit, int):
            raise SpecValidationError(
                    f'prio_limit must be an integer. Got {type(self.prio_limit)}')
        if not isinstance(self.stats_period, int):
            raise SpecValidationError(
                    f'stats_period must be an integer. Got {type(self.stats_period)}')


yaml.add_representer(CephExporterSpec, ServiceSpec.yaml_representer)


class TSOSpec(ServiceSpec):
    """
    Timestamp Oracle (``ceph-tso``) daemons of one TSO domain.

    The monitors elect one active daemon per domain; the others are hot
    standbys. Deploy two or more daemons on different hosts for failover.
    Each domain is a service of its own: ``service_id`` names the service and,
    unless ``domain`` is given, the domain too.
    """
    DEFAULT_PORT = 9280
    # TSOMonitor rejects longer domain names (kMaxNameLen)
    MAX_DOMAIN_LEN = 128
    # set per daemon by cephadm, so they must not come from the spec's config
    MANAGED_CONFIG_OPTIONS = ServiceSpec.MANAGED_CONFIG_OPTIONS + [
        'tso_domain',
        'tso_member_id',
        'tso_bind_addr',
        'tso_advertise_addr',
        'tso_eligible',
    ]

    def __init__(self,
                 service_type: str = 'tso',
                 service_id: Optional[str] = None,
                 placement: Optional[PlacementSpec] = None,
                 domain: Optional[str] = None,
                 port: Optional[int] = None,
                 eligible: bool = True,
                 config: Optional[Dict[str, str]] = None,
                 unmanaged: bool = False,
                 preview_only: bool = False,
                 networks: Optional[List[str]] = None,
                 extra_container_args: Optional[GeneralArgList] = None,
                 extra_entrypoint_args: Optional[GeneralArgList] = None,
                 custom_configs: Optional[List[CustomConfig]] = None,
                 ):
        assert service_type == 'tso'
        super(TSOSpec, self).__init__('tso', service_id=service_id,
                                      placement=placement,
                                      config=config,
                                      unmanaged=unmanaged,
                                      preview_only=preview_only,
                                      networks=networks,
                                      extra_container_args=extra_container_args,
                                      extra_entrypoint_args=extra_entrypoint_args,
                                      custom_configs=custom_configs)
        #: TSO domain the daemons join (default: the service id)
        self.domain = domain
        #: UDP and TCP port the daemons serve on (default 9280)
        self.port = port
        #: whether the daemons may become active; false gives standbys
        #: that never take over
        self.eligible = eligible

    def get_domain(self) -> str:
        return self.domain or str(self.service_id)

    def to_json(self) -> "OrderedDict[str, Any]":
        # ServiceSpec.to_json() drops falsy values; keep eligible: false
        ret = super(TSOSpec, self).to_json()
        if self.eligible is False:
            ret.setdefault('spec', {})['eligible'] = False
        return ret

    def get_port_start(self) -> List[int]:
        return [self.port or self.DEFAULT_PORT]

    def validate(self) -> None:
        super(TSOSpec, self).validate()
        domain = self.get_domain()
        if not re.match(r'^[a-zA-Z0-9_.-]+$', domain):
            raise SpecValidationError(
                f'Invalid TSO domain {domain!r}: only [a-zA-Z0-9_.-] allowed')
        if len(domain) > self.MAX_DOMAIN_LEN:
            raise SpecValidationError(
                f'TSO domain longer than {self.MAX_DOMAIN_LEN} characters')
        if self.port is not None:
            if isinstance(self.port, bool) or not isinstance(self.port, int) \
                    or not 1 <= self.port <= 65535:
                raise SpecValidationError(
                    f'Invalid TSO port {self.port!r}: must be an integer in 1-65535')
        if not isinstance(self.eligible, bool):
            raise SpecValidationError(
                f'TSO eligible must be true or false, got {self.eligible!r}')


yaml.add_representer(TSOSpec, ServiceSpec.yaml_representer)


class SMBClusterPublicIPSpec:
    # The SMBClusterIPSpec must be able to translate between what cephadm
    # knows about the system, networks using network addresses, and what
    # ctdb wants, an IP combined with a prefixlen and device names.
    def __init__(
        self,
        address: str,
        destination: Union[str, List[str], None] = None,
    ) -> None:
        self.address = address
        self.destination = destination
        self.validate()

    def validate(self) -> None:
        if not self.address:
            raise SpecValidationError('address value missing')
        if '/' not in self.address:
            raise SpecValidationError(
                'a combined address and prefix length is required'
            )
        # in the future we may want to enhance this to take IPs only and figure
        # out the prefixlen automatically. However, we going to start simple and
        # require prefix lengths just like ctdb itself does.
        try:
            # cache the parsed interface address internally
            self._addr_iface = ip_interface(self.address)
        except ValueError as err:
            raise SpecValidationError(
                f'Cannot parse interface address {self.address}'
            ) from err
        # we strongly prefer /{prefixlen} form, even if the user supplied
        # a netmask
        self.address = self._addr_iface.with_prefixlen

        self._destinations = []
        if not self.destination:
            return
        if isinstance(self.destination, str):
            _dests = [self.destination]
        elif isinstance(self.destination, list) and all(
            isinstance(v, str) for v in self.destination
        ):
            _dests = self.destination
        else:
            raise ValueError(
                'destination field must be a string or list of strings'
            )
        for dest in _dests:
            try:
                dnet = ip_network(dest)
            except ValueError as err:
                raise SpecValidationError(
                    f'Cannot parse network value {self.address}'
                ) from err
            self._destinations.append(dnet)

    def __eq__(self, other: Any) -> bool:
        try:
            return (
                other.address == self.address
                and other.destination == self.destination
            )
        except AttributeError:
            return NotImplemented

    def __repr__(self) -> str:
        return (
            f'SMBClusterPublicIPSpec({self.address!r}, {self.destination!r})'
        )

    def to_json(self) -> Dict[str, Any]:
        """Return a JSON-compatible representation of the SMBClusterPublicIPSpec."""
        out: Dict[str, Any] = {'address': self.address}
        if self.destination:
            out['destination'] = self.destination
        return out

    def to_strict(self) -> Dict[str, Any]:
        """Return a strictly formed expanded JSON-compatible representation of
        the spec. This is not round-trip-able.
        """
        # The strict form always contains destination as a list of strings.
        dests = [n.with_prefixlen for n in self._destinations]
        if not dests:
            dests = [self._addr_iface.network.with_prefixlen]
        return {
            'address': self.address,
            'destinations': dests,
        }

    @classmethod
    def from_json(cls, spec: Dict[str, Any]) -> 'SMBClusterPublicIPSpec':
        if 'address' not in spec:
            raise SpecValidationError(
                'SMB cluster public IP spec missing required field: address'
            )
        return cls(spec['address'], spec.get('destination'))

    @classmethod
    def convert_list(
        cls, arg: Optional[List[Any]]
    ) -> Optional[List['SMBClusterPublicIPSpec']]:
        if arg is None:
            return None
        assert isinstance(arg, list)
        out = []
        for value in arg:
            if isinstance(value, cls):
                out.append(value)
            elif hasattr(value, 'to_json'):
                out.append(cls.from_json(value.to_json()))
            elif isinstance(value, dict):
                out.append(cls.from_json(value))
            else:
                raise SpecValidationError(
                    f"Unknown type for SMBClusterPublicIPSpec: {type(value)}"
                )
        return out


class SMBClusterBindIPSpec:
    """Control what IPs the SMB services will listen on, not including
    dynamic IPs that are managed by CTDB.
    """
    def __init__(
        self,
        # single address
        address: Optional[str] = None,
        # >1 address specified as a network
        network: Optional[str] = None,
    ) -> None:
        self.address = address
        self.network = network
        self._networks: List[Union[IPv4Network, IPv6Network]] = []
        self.validate()

    def validate(self) -> None:
        try:
            netval = smbnet.to_network(
                network=self.network, address=self.address
            )
            self._networks = [netval]
        except ValueError as err:
            raise SpecValidationError(str(err)) from err

    def as_networks(self) -> List[Union[IPv4Network, IPv6Network]]:
        """Return a list of one or more IPv4 or IPv6 network objects."""
        if not self._networks:
            self.validate()
        return self._networks

    def as_network_strs(self) -> List[str]:
        """Return a list of strings containing one or more network (<ip>/<mask>
        style) values.
        """
        return [str(n) for n in self.as_networks()]

    def __eq__(self, other: Any) -> bool:
        try:
            return (
                other.address == self.address
                and other.network == self.network
            )
        except AttributeError:
            return NotImplemented

    def __repr__(self) -> str:
        if self.address:
            return f'SMBClusterBindIPSpec(address={self.address!r})'
        if self.network:
            return f'SMBClusterBindIPSpec(network={self.network!r})'
        raise ValueError('SMBClusterBindIPSpec missing address or network value')

    def to_simplified(self) -> Dict[str, Any]:
        """Return a serializable representation of SMBClusterBindIPSpec."""
        if self.address:
            return {'address': self.address}
        if self.network:
            return {'network': self.network}
        raise ValueError('SMBClusterBindIPSpec missing address or network value')

    def to_json(self) -> Dict[str, Any]:
        """Return a JSON-compatible dict."""
        return self.to_simplified()

    @classmethod
    def from_json(cls, spec: Dict[str, Any]) -> 'SMBClusterBindIPSpec':
        """Convert value from a JSON-compatible dict."""
        return cls(**spec)

    @classmethod
    def convert_list(
        cls, arg: Optional[List[Any]]
    ) -> Optional[List['SMBClusterBindIPSpec']]:
        """Convert a list of values into a list of SMBClusterBindIPSpec objects.
        Ignores None inputs returning None.
        """
        if arg is None:
            return None
        assert isinstance(arg, list)
        out = []
        for value in arg:
            if isinstance(value, cls):
                out.append(value)
            elif hasattr(value, 'to_json'):
                out.append(cls.from_json(value.to_json()))
            elif isinstance(value, dict):
                out.append(cls.from_json(value))
            else:
                raise SpecValidationError(
                    f"Unknown type for SMBClusterBindIPSpec: {type(value)}"
                )
        return out


class SSLParameters:
    def __init__(
        self,
        enabled: bool = False,
        ssl_cert: Optional[str] = None,
        ssl_key: Optional[str] = None,
        ssl_ca_cert: Optional[str] = None,
        certificate_source: Optional[str] = None,
    ):
        self.enabled = enabled
        self.ssl_cert = ssl_cert
        self.ssl_key = ssl_key
        self.ssl_ca_cert = ssl_ca_cert
        self.certificate_source = certificate_source
        self.validate()

    def validate(
        self,
        component: str = "ssl",
        ca_cert_required: bool = False,
    ) -> None:
        if not self.enabled:
            return
        missing: list[Any] = []
        if not self.certificate_source:
            missing.append("certificate_source")
        if self.certificate_source == 'inline':
            if not self.ssl_cert:
                missing.append("ssl_cert")
            if not self.ssl_key:
                missing.append("ssl_key")
            if ca_cert_required and not self.ssl_ca_cert:
                missing.append("ssl_ca_cert")
        if missing:
            raise ValueError(
                f"[{component}] SSL is enabled "
                f"but the following fields are missing: {', '.join(missing)}"
            )

    @classmethod
    def from_dict(cls, data: Any) -> 'SSLParameters':
        if not isinstance(data, dict):
            return cls(enabled=False)

        return cls(
            enabled=data.get('enabled', False),
            ssl_cert=data.get('ssl_cert'),
            ssl_key=data.get('ssl_key'),
            ssl_ca_cert=data.get('ssl_ca_cert'),
            certificate_source=data.get('certificate_source'),
        )

    def to_json(self) -> Dict[str, Any]:
        return {
            'enabled': self.enabled,
            'ssl_cert': self.ssl_cert,
            'ssl_key': self.ssl_key,
            'ssl_ca_cert': self.ssl_ca_cert,
            'certificate_source': self.certificate_source,
        }


class SMBExternalCephCluster:
    """Configure access to a non-local Ceph cluster for SMB services."""
    def __init__(
        self,
        alias: str,
        fsid: str,
        mon_host: str,
        # default user and key
        user: Optional[str] = None,
        key: Optional[str] = None,
        rgw_user: Optional[str] = None,
        rgw_key: Optional[str] = None,
    ) -> None:
        self.alias = alias
        self.fsid = fsid
        self.mon_host = mon_host
        self.user = user
        self.key = key
        self.rgw_user = rgw_user
        self.rgw_key = rgw_key
        self.validate()

    def validate(self) -> None:
        if not self.alias:
            raise SpecValidationError('an alias value is required')
        if not self.fsid:
            raise SpecValidationError('an fsid value is required')
        if not self.mon_host:
            raise SpecValidationError('a mon_host value is required')

        # Validate CephFS credentials (user+key pair)
        has_user = self.user is not None and self.user != ''
        has_key = self.key is not None and self.key != ''
        if has_user != has_key:
            raise SpecValidationError(
                'CephFS credentials must be provided as a complete pair: '
                'both user and key are required if either is specified'
            )

        # Validate RGW credentials (rgw_user+rgw_key pair)
        has_rgw_user = self.rgw_user is not None and self.rgw_user != ''
        has_rgw_key = self.rgw_key is not None and self.rgw_key != ''
        if has_rgw_user != has_rgw_key:
            raise SpecValidationError(
                'RGW credentials must be provided as a complete pair: '
                'both rgw_user and rgw_key are required if either is specified'
            )

        # Ensure at least one complete credential pair is provided
        has_cephfs_creds = has_user and has_key
        has_rgw_creds = has_rgw_user and has_rgw_key
        if not has_cephfs_creds and not has_rgw_creds:
            raise SpecValidationError(
                'at least one complete credential pair is required: '
                'either (user+key) for CephFS or (rgw_user+rgw_key) for RGW'
            )

    def __repr__(self) -> str:
        _names = ['alias', 'fsid', 'mon_host', 'user', 'key', 'rgw_user', 'rgw_key']
        fields = ', '.join(f'{n}={getattr(self, n, "")!r}' for n in _names)
        return f'{self.__class__.__name__}({fields})'

    def to_simplified(self) -> Dict[str, Any]:
        """Return a serializable representation of SMBExternalCephCluster."""
        result: Dict[str, Any] = {
            'alias': self.alias,
            'fsid': self.fsid,
            'mon_host': self.mon_host,
        }

        # Only include CephFS credentials if they are set
        if self.user:
            result['user'] = self.user
        if self.key:
            result['key'] = self.key

        # Only include RGW credentials if they are set
        if self.rgw_user:
            result['rgw_user'] = self.rgw_user
        if self.rgw_key:
            result['rgw_key'] = self.rgw_key

        return result

    def to_json(self) -> Dict[str, Any]:
        """Return a JSON-compatible dict."""
        return self.to_simplified()

    @classmethod
    def from_json(cls, spec: Dict[str, Any]) -> 'SMBExternalCephCluster':
        """Convert value from a JSON-compatible dict."""
        return cls(**spec)

    @classmethod
    def convert_list(
        cls, arg: Optional[List[Any]]
    ) -> Optional[List['SMBExternalCephCluster']]:
        """Convert a list of values into a list of SMBExternalCephCluster objects.
        Ignores None inputs returning None.
        """
        if arg is None:
            return None
        assert isinstance(arg, list)
        out = []
        for value in arg:
            if isinstance(value, cls):
                out.append(value)
            elif hasattr(value, 'to_json'):
                out.append(cls.from_json(value.to_json()))
            elif isinstance(value, dict):
                out.append(cls.from_json(value))
            else:
                raise SpecValidationError(
                    f"Unknown type for {cls.__name__}: {type(value)}"
                )
        return out


class SMBSpec(ServiceSpec):
    service_type = 'smb'
    _valid_features = smbconst.FEATURES
    _valid_service_names = smbconst.SERVICES
    _default_cluster_meta_obj = 'cluster.meta.json'
    _default_cluster_lock_obj = 'cluster.meta.lock'

    def __init__(
        self,
        # --- common service spec args ---
        service_type: str = 'smb',
        service_id: Optional[str] = None,
        placement: Optional[PlacementSpec] = None,
        count: Optional[int] = None,
        config: Optional[Dict[str, str]] = None,
        unmanaged: bool = False,
        preview_only: bool = False,
        networks: Optional[List[str]] = None,
        # --- smb specific values ---
        # cluster_id - a name identifying the smb "cluster" this daemon
        # is part of. A cluster may be made up of one or more services
        # sharing a common configuration.
        cluster_id: str = '',
        # features - a list of terms enabling specific deployment features.
        # terms include: 'domain' to enable Active Dir. Domain membership.
        features: Optional[List[str]] = None,
        # config_uri - a pseudo-uri that resolves to a configuration source
        # that the samba-container can load. A ceph based samba container will
        # be typically storing configuration in rados (rados:// prefix)
        config_uri: str = '',
        # join_sources - a list of pseudo-uris that resolve to a (JSON) blob
        # containing data the samba-container can use to join a domain. A ceph
        # based samba container may typically use a rados uri or a mon
        # config-key store uri (example:
        # `rados:mon-config-key:smb/config/mycluster/join1.json`).
        join_sources: Optional[List[str]] = None,
        # user_sources - a list of pseudo-uris that resolve to a (JSON) blob
        # containing data the samba-container can use to create users (and/or
        # groups). A ceph based samba container may typically use a rados uri
        # or a mon config-key store uri (example:
        # `rados:mon-config-key:smb/config/mycluster/join1.json`).
        user_sources: Optional[List[str]] = None,
        # custom_dns -  a list of IP addresses that will be set up as custom
        # dns servers for the samba container.
        custom_dns: Optional[List[str]] = None,
        # include_ceph_users - A list of ceph auth entity names that will be
        # automatically added to the ceph keyring provided to the samba
        # container.
        include_ceph_users: Optional[List[str]] = None,
        # cluster_meta_uri - a pseudo-uri that resolves to a (rados) object
        # that will store information about the state of samba cluster members
        cluster_meta_uri: Optional[str] = None,
        # cluster_lock_uri - a pseudo-uri that resolves to a (rados) object
        # that will be used by CTDB for a cluster leader / recovery lock.
        cluster_lock_uri: Optional[str] = None,
        # cluster_public_addrs - A list of SMB cluster public IP specs.
        # If supplied, these will be used to esatablish floating virtual ips
        # managed by Samba CTDB cluster subsystem.
        cluster_public_addrs: Optional[List[SMBClusterPublicIPSpec]] = None,
        # custom_ports - A mapping of services to ports. If a service is
        # not listed the default port will be used.
        custom_ports: Optional[Dict[str, int]] = None,
        bind_addrs: Optional[List[SMBClusterBindIPSpec]] = None,
        ssl: Optional[bool] = None,
        ssl_certificates: Optional[Dict[str, SSLParameters]] = None,
        # === remote control server ===
        remote_control_ssl_cert: Optional[str] = None,
        remote_control_ssl_key: Optional[str] = None,
        remote_control_ca_cert: Optional[str] = None,
        # == keybridge ==
        keybridge_kmip_ssl_cert: Optional[str] = None,
        keybridge_kmip_ssl_key: Optional[str] = None,
        keybridge_kmip_ca_cert: Optional[str] = None,
        # === cluster configs ===
        # ceph_cluster_configs - An optional list of extra ceph clusters
        # typically external to the current cluster that the smb services
        # may be permitted to connect to
        ceph_cluster_configs: Optional[List[SMBExternalCephCluster]] = None,
        # tunables - fine grained options/overrides to be used when deploying
        # smb services
        tunables: Optional[Dict[str, str]] = None,
        # --- general tweaks ---
        extra_container_args: Optional[GeneralArgList] = None,
        extra_entrypoint_args: Optional[GeneralArgList] = None,
        custom_configs: Optional[List[CustomConfig]] = None,
    ) -> None:
        if service_type != self.service_type:
            raise ValueError(f'invalid service_type: {service_type!r}')

        self.ssl_certificates = {
            name: (
                value
                if isinstance(value, SSLParameters)
                else SSLParameters.from_dict(value)
            )
            for name, value in (ssl_certificates or {}).items()
        }
        any_ssl = any(p.enabled for p in self.ssl_certificates.values())
        super().__init__(
            self.service_type,
            service_id=service_id,
            placement=placement,
            count=count,
            config=config,
            ssl=any_ssl,
            unmanaged=unmanaged,
            preview_only=preview_only,
            networks=networks,
            extra_container_args=extra_container_args,
            extra_entrypoint_args=extra_entrypoint_args,
            custom_configs=custom_configs,
        )
        self.cluster_id = cluster_id
        self.features = features or []
        self.config_uri = config_uri
        self.join_sources = join_sources or []
        self.user_sources = user_sources or []
        self.custom_dns = custom_dns or []
        self.include_ceph_users = include_ceph_users or []
        self.cluster_meta_uri = cluster_meta_uri
        self.cluster_lock_uri = cluster_lock_uri
        self.cluster_public_addrs = SMBClusterPublicIPSpec.convert_list(
            cluster_public_addrs
        )
        self.custom_ports = custom_ports
        self.bind_addrs = SMBClusterBindIPSpec.convert_list(bind_addrs)
        self.remote_control_ssl_cert = remote_control_ssl_cert
        self.remote_control_ssl_key = remote_control_ssl_key
        self.remote_control_ca_cert = remote_control_ca_cert
        self.keybridge_kmip_ssl_cert = keybridge_kmip_ssl_cert
        self.keybridge_kmip_ssl_key = keybridge_kmip_ssl_key
        self.keybridge_kmip_ca_cert = keybridge_kmip_ca_cert
        self.ceph_cluster_configs = SMBExternalCephCluster.convert_list(
            ceph_cluster_configs
        )
        self.tunables = tunables or {}
        self.validate()

    def validate(self) -> None:
        if not self.cluster_id:
            raise ValueError('a valid cluster_id is required')
        if not self.config_uri:
            raise ValueError('a valid config_uri is required')
        if self.features:
            invalid = set(self.features).difference(self._valid_features)
            if invalid:
                raise ValueError(
                    f'invalid feature flags: {", ".join(invalid)}'
                )
        _clustered = smbconst.CLUSTERED
        if _clustered in self.features and not self.cluster_meta_uri:
            # derive a cluster meta uri from config uri by default (if possible)
            self.cluster_meta_uri = self._derive_cluster_uri(
                self.config_uri,
                self._default_cluster_meta_obj,
            )
        if _clustered not in self.features and self.cluster_meta_uri:
            raise ValueError(
                'cluster meta uri unsupported when "clustered" feature not set'
            )
        if _clustered in self.features and not self.cluster_lock_uri:
            # derive a cluster meta uri from config uri by default (if possible)
            self.cluster_lock_uri = self._derive_cluster_uri(
                self.config_uri,
                self._default_cluster_lock_obj,
            )
        if _clustered not in self.features and self.cluster_lock_uri:
            raise ValueError(
                'cluster lock uri unsupported when "clustered" feature not set'
            )
        for spec in self.cluster_public_addrs or []:
            spec.validate()
        for key in self.custom_ports or {}:
            if key not in self._valid_service_names:
                raise ValueError(f'{key} is not a valid service name')
        # TLS certificate validation
        for feature_name, ssl_params in self.ssl_certificates.items():
            ssl_params.validate(
                component=feature_name,
                ca_cert_required=feature_name in smbconst.CA_CERT_REQUIRED_FEATURES
            )

    def _derive_cluster_uri(self, uri: str, objname: str) -> str:
        if not uri.startswith(('rados://', 'mem:')):
            raise ValueError('invalid uri scheme for cluster metadata')
        parts = uri[8:].split('/')
        parts[-1] = objname
        uri = 'rados://' + '/'.join(parts)
        return uri

    def _default_ports(self) -> Dict[str, int]:
        return dict(smbconst.DEFAULT_PORTS)

    def service_ports(self) -> Dict[str, int]:
        ports = self._default_ports()
        if self.custom_ports:
            ports.update(self.custom_ports)
        return ports

    def metrics_exporter_port(self) -> int:
        return self.service_ports()[smbconst.SMBMETRICS]

    def get_port_start(self) -> List[int]:
        _ports = self.service_ports()
        ports = [_ports[smbconst.SMB], _ports[smbconst.SMBMETRICS]]
        if smbconst.CLUSTERED in self.features:
            ports.append(_ports[smbconst.CTDB])
        return ports

    def strict_cluster_ip_specs(self) -> List[Dict[str, Any]]:
        return [s.to_strict() for s in (self.cluster_public_addrs or [])]

    def bind_networks(self) -> List[str]:
        """Return a list of all networks (as an addr/mask) that this service is
        permitted to bind to.
        """
        out = []
        for ba in self.bind_addrs or []:
            out.extend(ba.as_network_strs())
        return out

    def to_json(self) -> "OrderedDict[str, Any]":
        obj = super().to_json()
        spec = obj.get('spec')
        if spec and spec.get('cluster_public_addrs'):
            spec['cluster_public_addrs'] = [
                a.to_json() for a in spec['cluster_public_addrs']
            ]
        if spec and spec.get('bind_addrs'):
            spec['bind_addrs'] = [a.to_json() for a in spec['bind_addrs']]
        if spec and spec.get('ceph_cluster_configs'):
            spec['ceph_cluster_configs'] = [
                c.to_json() for c in spec['ceph_cluster_configs']
            ]
        if spec and spec.get('ssl_certificates'):
            spec['ssl_certificates'] = {
                k: v.to_json() for k, v in self.ssl_certificates.items()
            }
        return obj


class AgentSpec(ServiceSpec):
    """
    Spec of the cephadm agent service.

    The agent listener always serves TLS with a cephadm-signed certificate:
    without one the agent cannot be reached by the mgr. ``ssl`` and
    ``certificate_source`` therefore default to ``true`` and
    ``cephadm-signed`` when they are not set (as in specs written by hand or
    stored by older releases), and any other value is rejected.
    """

    def __init__(self,
                 service_type: str = 'agent',
                 ssl: Optional[bool] = True,
                 certificate_source: Optional[str] = None,
                 **kwargs: Any) -> None:
        assert service_type == 'agent'
        super(AgentSpec, self).__init__(
            'agent',
            ssl=True if ssl is None else ssl,
            certificate_source=(certificate_source
                                or CertificateSource.CEPHADM_SIGNED.value),
            **kwargs
        )

    def validate(self) -> None:
        if self.ssl is not True:
            raise SpecValidationError(
                'The agent service always uses TLS: "ssl" must be true or unset')
        if self.certificate_source != CertificateSource.CEPHADM_SIGNED.value:
            raise SpecValidationError(
                'The agent service only supports cephadm-signed certificates: '
                f'"certificate_source" must be "{CertificateSource.CEPHADM_SIGNED.value}" '
                f'or unset, got "{self.certificate_source}"')
        super(AgentSpec, self).validate()


yaml.add_representer(AgentSpec, ServiceSpec.yaml_representer)


class NodeProxySpec(ServiceSpec):
    def __init__(self,
                 service_type: str,
                 placement: Optional[PlacementSpec] = None,
                 ssl: Optional[bool] = True,
                 certificate_source: Optional[str] = None,
                 unmanaged: bool = False,
                 preview_only: bool = False,
                 extra_container_args: Optional[GeneralArgList] = None,
                 extra_entrypoint_args: Optional[GeneralArgList] = None,
                 custom_configs: Optional[List[CustomConfig]] = None,
                 ) -> None:
        assert service_type == 'node-proxy'
        super(NodeProxySpec, self).__init__(
            'node-proxy',
            placement=placement,
            ssl=ssl,
            certificate_source=certificate_source,
            unmanaged=unmanaged,
            preview_only=preview_only,
            extra_container_args=extra_container_args,
            extra_entrypoint_args=extra_entrypoint_args,
            custom_configs=custom_configs,
        )
        self.validate()


yaml.add_representer(NodeProxySpec, ServiceSpec.yaml_representer)
yaml.add_representer(SMBSpec, ServiceSpec.yaml_representer)
