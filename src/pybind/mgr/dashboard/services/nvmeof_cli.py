# -*- coding: utf-8 -*-
import errno
import inspect
import json
import logging
from abc import ABC, abstractmethod
from collections.abc import Mapping
from enum import Enum
from typing import Annotated, Any, Callable, Dict, List, NamedTuple, Optional, \
    Type, Union, get_args, get_origin, get_type_hints

import yaml
from mgr_module import CLICheckNonemptyFileInput, HandleCommandResult
from prettytable import PrettyTable

from ..cli import DBCLICommand
from ..exceptions import DashboardException
from ..model.nvmeof import CliEmptyMessage, CliFieldTransformer, CliFlags, CliHeader
from ..rest_client import RequestException
from .nvmeof_conf import ManagedByOrchestratorException, \
    NvmeofGatewayAlreadyExists, NvmeofGatewaysConfig

logger = logging.getLogger(__name__)


@DBCLICommand.Read('dashboard nvmeof-gateway-list')
def list_nvmeof_gateways(_):
    '''
    List NVMe-oF gateways
    '''
    return 0, json.dumps(NvmeofGatewaysConfig.get_gateways_config()), ''


@DBCLICommand.Write('dashboard nvmeof-gateway-add')
@CLICheckNonemptyFileInput(desc='NVMe-oF gateway configuration')
def add_nvmeof_gateway(_, inbuf, name: str, group: str, daemon_name: str):
    '''
    Add NVMe-oF gateway configuration. Gateway URL read from -i <file>
    '''
    service_url = inbuf
    try:
        NvmeofGatewaysConfig.add_gateway(name, service_url, group, daemon_name)
        return 0, 'dashboard nvmeof-gateway-add: Successful', ''
    except NvmeofGatewayAlreadyExists as ex:
        return -errno.EEXIST, '', str(ex)
    except ManagedByOrchestratorException as ex:
        return -errno.EINVAL, '', str(ex)
    except RequestException as ex:
        return -errno.EINVAL, '', str(ex)


@DBCLICommand.Write('dashboard nvmeof-gateway-rm')
def remove_nvmeof_gateway(_, name: str, daemon_name: str = ''):
    '''
    Remove NVMe-oF gateway configuration
    '''
    try:
        NvmeofGatewaysConfig.remove_gateway(name, daemon_name)
        return 0, 'dashboard nvmeof-gateway-rm: Successful', ''
    except ManagedByOrchestratorException as ex:
        return -errno.EINVAL, '', str(ex)


MULTIPLES = ['', "K", "M", "G", "T", "P"]
UNITS = {
    f"{prefix}{suffix}": 1024 ** mult
    for mult, prefix in enumerate(MULTIPLES)
    for suffix in ['', 'B', 'iB']
    if not (prefix == '' and suffix == 'iB')
}


def escape_address_if_ipv6(addr: str) -> str:
    ret_addr = addr
    if ":" in addr and not addr.strip().startswith("["):
        ret_addr = f"[{addr}]"
    return ret_addr


def _normalize_to_list(value: Any) -> List[Any]:
    if value is None:
        return []
    if isinstance(value, list):
        return value
    return [value]


def format_host_updates(args: Dict[str, Any],
                        template_wildcard: str,
                        template_item: str,
                        host_arg: str = 'host_nqn',
                        nqn_arg: str = 'nqn',
                        wildcard_value: str = '*') -> str:
    nqn = args.get(nqn_arg)
    hosts = _normalize_to_list(args.get(host_arg))

    messages: List[str] = []
    for host in hosts:
        if host == wildcard_value:
            messages.append(template_wildcard.format(nqn=nqn))
        else:
            messages.append(template_item.format(nqn=nqn, host_nqn=host))
    return "\n".join(messages)


def convert_to_bytes(size: Union[int, str], default_unit=None):
    if isinstance(size, int):
        number = size
        size = str(size)
    else:
        num_str = ''.join(filter(str.isdigit, size))
        number = int(num_str)
    unit_str = ''.join(filter(str.isalpha, size))
    if not unit_str:
        if not default_unit:
            raise ValueError("default unit was not provided")
        logger.warning(
            "No unit specified for size '%s', assuming %s. "
            "Use a unit suffix (e.g. 10GB) to avoid ambiguity.",
            number, default_unit
        )
        unit_str = default_unit

    if unit_str in UNITS:
        return number * UNITS[unit_str]
    raise ValueError(f"Invalid unit: {unit_str}")


def convert_from_bytes(num_in_bytes):
    units = ['B', 'KB', 'MB', 'GB', 'TB', 'PB']
    size = float(num_in_bytes)
    unit_index = 0

    while size >= 1024 and unit_index < len(units) - 1:
        size /= 1024
        unit_index += 1

    # Round to no decimal if it's an integer, otherwise show 1 decimal place
    if size.is_integer():
        size_str = f"{int(size)}"
    else:
        size_str = f"{size:.1f}"

    return f"{size_str}{units[unit_index]}"


def resolve_nvmeof_server_address(
    *,
    server_address: Optional[str] = None,
    traddr: Optional[str] = None,
    require: bool = False,
) -> Optional[str]:
    sa = (server_address or "").strip() or None
    ta = (traddr or "").strip() or None

    if sa and ta:
        raise DashboardException(
            msg="Pass either 'server_address' or deprecated 'traddr', not both.",
            code="server_address_and_traddr_mutually_exclusive",
            http_status_code=400,
            component="nvmeof",
        )

    resolved = sa or ta

    if require and not resolved:
        raise DashboardException(
            msg="Missing required gateway address: 'server_address' (or deprecated 'traddr').",
            code="missing_server_address",
            http_status_code=400,
            component="nvmeof",
        )

    return resolved


class OutputFormatter(ABC):
    @abstractmethod
    def format_output(self, data, model, template_context: Optional[Dict] = None):
        """Format the given data for output."""
        raise NotImplementedError()


class AnnotatedDataTextOutputFormatter(OutputFormatter):
    def _snake_case_to_title(self, s):
        return s.replace('_', ' ').title()

    def _create_table(self, field_names):
        table = PrettyTable(border=True)
        titles = [self._snake_case_to_title(field) for field in field_names]
        table.field_names = titles
        table.align = 'l'
        table.padding_width = 0
        return table

    def _get_text_output(self, data):
        if isinstance(data, list):
            return self._get_list_text_output(data)
        return self._get_object_text_output(data)

    def _get_row(self, columns, data_obj):
        row = []
        for col in columns:
            col_val = data_obj.get(col)
            if col_val is None:
                col_val = ''
            row.append(str(col_val))
        return row

    def _get_list_text_output(self, data):
        columns = list(dict.fromkeys([key for obj in data for key in obj.keys()]))
        if not columns:
            return ''
        table = self._create_table(columns)
        for d in data:
            table.add_row(self._get_row(columns, d))
        return table.get_string()

    def _get_object_text_output(self, data):
        columns = [k for k in data.keys() if k not in ["status", "error_message"]]
        if not columns:
            return ''
        table = self._create_table(columns)
        table.add_row(self._get_row(columns, data))
        return table.get_string()

    def _is_list_of_complex_type(self, value):
        if not isinstance(value, list):
            return False

        if not value:
            return None

        primitives = (int, float, str, bool, bytes)

        return not isinstance(value[0], primitives)

    def _select_list_field(self, data: Dict) -> Optional[str]:
        for key, value in data.items():
            if self._is_list_of_complex_type(value):
                return key
        return None

    def is_namedtuple_type(self, obj):
        return isinstance(obj, type) and issubclass(obj, tuple) and hasattr(obj, '_fields')

    def get_enum_class(self, maybe_enum: Any) -> Optional[Type[Enum]]:
        if isinstance(maybe_enum, type) and issubclass(maybe_enum, Enum):
            return maybe_enum
        if issubclass(type(maybe_enum), Enum):
            return type(maybe_enum)
        return None

    # pylint: disable=too-many-branches, too-many-nested-blocks
    def process_dict(self, input_dict: dict,
                     nt_class: Type[NamedTuple],
                     is_top_level: bool,
                     template_context: Optional[Dict] = None) -> Union[Dict, str, List]:
        result: Dict = {}
        if not input_dict:
            return result
        hints = get_type_hints(nt_class, include_extras=True)

        for field, type_hint in hints.items():
            if field not in input_dict:
                continue

            value = input_dict[field]
            origin = get_origin(type_hint)

            actual_type = type_hint
            annotations = []
            output_name = field
            skip = False
            empty_message_template = None

            if origin is Annotated:
                actual_type, *annotations = get_args(type_hint)
                for annotation in annotations:
                    if annotation == CliFlags.DROP:
                        skip = True
                        break
                    if isinstance(annotation, CliHeader):
                        output_name = annotation.label
                    if isinstance(annotation, CliEmptyMessage):
                        empty_message_template = annotation.template

                for annotation in annotations:
                    if isinstance(annotation, CliFieldTransformer):
                        value = annotation.transform(value)
                    if is_top_level and annotation == CliFlags.EXCLUSIVE_LIST:
                        assert get_origin(actual_type) == list
                        assert len(get_args(actual_type)) == 1
                        if not value and empty_message_template:
                            format_dict = {**input_dict}
                            if template_context:
                                format_dict.update(template_context)
                            try:
                                return empty_message_template.format(**format_dict)
                            except KeyError as e:
                                logger.warning(
                                    "Missing template variable %s in empty message template: %s",
                                    e, empty_message_template
                                )
                                # Fall back to returning the template as-is if formatting fails
                                return empty_message_template
                        return [self.process_dict(item, get_args(actual_type)[0],
                                                  False, template_context) for item in value]
                    if is_top_level and annotation == CliFlags.EXCLUSIVE_RESULT:
                        return f"Failure: {input_dict.get('error_message')}" if bool(
                            input_dict[field]) else "Success"
                    if annotation == CliFlags.SIZE:
                        value = convert_from_bytes(int(input_dict[field]))
                    elif annotation == CliFlags.PROMOTE_INTERNAL_FIELDS:
                        object_to_promote = self.process_dict(
                            value, actual_type, False, template_context)
                        if isinstance(object_to_promote, dict):
                            for field_name, value in object_to_promote.items():
                                result[field_name] = value
                            skip = True

            if skip:
                continue

            # If it's a nested namedtuple and value is a dict, recurse
            if self.is_namedtuple_type(actual_type) and isinstance(value, dict):
                result[output_name] = self.process_dict(value, actual_type, False)
            # If it's an enum type or enum instance, take its name
            elif (enum_cls := self.get_enum_class(actual_type)):
                result[output_name] = enum_cls(value).name
            else:
                result[output_name] = value

        return result

    def _convert_to_text_output(self, data, model, template_context: Optional[Dict] = None):
        data = self.process_dict(data, model, True, template_context)
        if isinstance(data, str):
            return data
        return self._get_text_output(data)

    def format_output(self, data, model, template_context: Optional[Dict] = None):
        return self._convert_to_text_output(data, model, template_context)


class NvmeofCLICommand(DBCLICommand):
    desc: str

    def __init__(self,
                 prefix,
                 model: Type[NamedTuple],
                 alias: Optional[str] = None,
                 perm: str = 'rw',
                 poll: bool = False,
                 success_message_template: Optional[str] = None,
                 success_message_map: Optional[Dict[str, Any]] = None,
                 success_message_fn: Optional[Callable[[Dict[str, Any]], str]] = None,
                 deprecated_params: Optional[Dict[str, str]] = None):
        super().__init__(prefix, perm, poll)
        self._output_formatter = AnnotatedDataTextOutputFormatter()
        self._model = model
        self._alias = alias
        self._alias_cmd: Optional[NvmeofCLICommand] = None

        self._success_message_template = success_message_template
        self._success_message_map = success_message_map or {}
        self._success_message_fn = success_message_fn
        self._func_defaults: Dict[str, Any] = {}
        self._deprecated_params: Dict[str, str] = deprecated_params or {}

    def __call__(self, func):
        resp = super().__call__(func)
        self._func_defaults = self._compute_func_defaults()

        if self._alias:
            self._alias_cmd = NvmeofCLICommand(
                self._alias,
                model=self._model,
                success_message_template=self._success_message_template,
                success_message_map=self._success_message_map,
                success_message_fn=self._success_message_fn,
                deprecated_params=self._deprecated_params,
            )
            self._alias_cmd(func)
            self._alias_cmd._func_defaults = self._alias_cmd._compute_func_defaults()

        self._use_api_endpoint_desc_if_available(func)
        return resp

    def _use_api_endpoint_desc_if_available(self, func):
        if not self.desc and hasattr(func, 'doc_info'):
            self.desc = func.doc_info.get('summary', '')

    def _compute_func_defaults(self) -> Dict[str, Any]:
        defaults: Dict[str, Any] = {}
        sig = inspect.signature(self.func)

        for name, param in sig.parameters.items():
            if name in DBCLICommand.KNOWN_ARGS:
                continue
            if name not in self.arg_spec:
                continue
            if param.default is not inspect.Parameter.empty:
                defaults[name] = param.default

        return defaults

    def _stringify(self, value: Any) -> str:
        if isinstance(value, (bytes, bytearray)):
            return value.decode('utf-8', errors='replace')

        if isinstance(value, (list, tuple)):
            try:
                return ','.join(self._stringify(v) for v in value)
            except (TypeError, ValueError):
                return str(value)

        return str(value)

    def _args_map_from_argspec(self,
                               cmd_dict: Dict[str, Any],
                               inbuf: Optional[str] = None) -> Dict[str, Any]:
        kwargs, specials = self._collect_args_by_argspec(cmd_dict)
        kwargs = kwargs or {}
        specials = specials or {}

        if inbuf and 'inbuf' in specials:
            kwargs['inbuf'] = inbuf

        return {**self._func_defaults, **kwargs}

    def _apply_single_map_spec(
        self,
        spec: Union[str, dict, Callable],
        raw: Any,
        fields: Dict[str, Any],
    ) -> Any:
        """
        spec can be:
          - dict mapping exact raw values to literal/callable
          - callable(value, fields)
          - literal value (e.g. string)
        """
        if callable(spec):
            return spec(raw, fields)

        if isinstance(spec, dict):
            if raw in spec:
                val = spec[raw]
                return val(raw, fields) if callable(val) else val
            return raw
        return spec

    def _apply_success_message_map(self, fields: Dict[str, Any]) -> Dict[str, Any]:
        out = dict(fields)
        for field, spec in self._success_message_map.items():
            raw = out.get(field)
            try:
                out[field] = self._apply_single_map_spec(spec, raw, out)
            # pylint: disable=broad-except
            except Exception:
                logger.warning("Failed applying success_message_map for field %s",
                               field, exc_info=True)
        return out

    def get_success_msg(self, args_map: Dict[str, Any], response: Any) -> Optional[str]:
        merged_fields: Dict[str, Any]

        if isinstance(response, Mapping):
            merged_fields = {**args_map, **dict(response)}
        else:
            merged_fields = dict(args_map)

        if self._success_message_fn:
            try:
                return self._success_message_fn(merged_fields)
            # pylint: disable=broad-except
            except Exception:
                logger.warning("success_message_fn failed for %s", self.prefix, exc_info=True)
                return None

        return self._format_success_message_from_args(args_map, response)

    def _format_success_message_from_args(self,
                                          args_map: Dict[str, Any],
                                          response: Any) -> Optional[str]:
        if not self._success_message_template:
            return None

        resp_map: Dict[str, Any] = dict(response) if isinstance(response, Mapping) else {}

        try:
            fields_dict = {**args_map, **resp_map}
            fields_dict = self._apply_success_message_map(fields_dict)
            str_map = {k: self._stringify(v) for k, v in fields_dict.items()}
            return self._success_message_template.format(**str_map)
        # pylint: disable=broad-except
        except Exception:
            logger.warning("Success message template failed for %s", self.prefix, exc_info=True)
            return None

    def _check_required_params(self, cmd_dict: Dict[str, Any]) -> Optional[str]:
        for index, name in enumerate(self.arg_spec):
            if name in self.KNOWN_ARGS:
                continue
            if index >= self.first_default:
                break
            if cmd_dict.get(name) is None:
                return f"missing required parameter: --{name}"
        return None

    def call(self,
             mgr: Any,
             cmd_dict: Dict[str, Any],
             inbuf: Optional[str] = None) -> HandleCommandResult:
        deprecated_warnings = ''
        try:
            missing = self._check_required_params(cmd_dict)
            if missing:
                return HandleCommandResult(-errno.EINVAL, '', missing)
            out_format = cmd_dict.get('format')
            args_map = self._args_map_from_argspec(cmd_dict, inbuf)

            if out_format == 'plain' or not out_format:
                for param, msg in self._deprecated_params.items():
                    if args_map.get(param) is not None:
                        deprecated_warnings += f"\nWarning: {msg}"

            ret = super().call(mgr, cmd_dict, inbuf)
            if ret is None:
                ret = {}

            if out_format == 'plain' or not out_format:
                message: Optional[str] = None
                try:
                    message = self.get_success_msg(args_map, ret)
                # pylint: disable=broad-except
                except Exception:
                    logger.warning("Formatting of success message failed for %s",
                                   self.prefix, exc_info=True)

                # Pass args_map as template_context for variable substitution in empty messages
                # This ensures parameters like 'nqn' are available without polluting the data
                out = message if message else self._output_formatter.format_output(
                    ret, self._model, template_context=args_map
                )
                # Bare EXCLUSIVE_RESULT "Success" is not actionable for operators.
                if out == 'Success':
                    out = f'{self.prefix}: Successful'
                elif isinstance(out, str) and out.startswith('Failure: '):
                    err = out[len('Failure: '):].strip()
                    out = f'{self.prefix}: Failed' + (f' ({err})' if err else '')
                wrn_msg = ret.get('error_message', '') if isinstance(ret, dict) else ''
                if wrn_msg:
                    out += f"\nWarning: {wrn_msg}"
                out += deprecated_warnings

            elif out_format == 'json':
                out = json.dumps(ret, indent=4)
            elif out_format == 'yaml':
                out = yaml.dump(ret)
            else:
                return HandleCommandResult(-errno.EINVAL, '',
                                           f"format '{out_format}' is not implemented")

            return HandleCommandResult(0, out, '')

        # pylint: disable=broad-except
        except Exception as e:
            return HandleCommandResult(-errno.EINVAL, '', str(e))
