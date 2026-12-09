"""Anchor-style IDL field models from the Composer client.

Ported from ``app/src/lib/composer.ts`` in ``staccDOTsol/ftl`` (functions
``typeLabel``, ``describeType``, ``normalizeValue``, ``coerceArgs``, and
``looseJson``). The client turns a published IDL into values the Composer
service accepts. Argument bytes of a *learned* interface stay opaque; that
rule lives in ``monte.composer.learned``.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import Any, Mapping

IdlType = Any
Json = Any

_INT = re.compile(r"^(u|i)(8|16|32|64|128|256)$")
_ADDRESS = re.compile(r"^[1-9A-HJ-NP-Za-km-z]{32,44}$")
_WHOLE = re.compile(r"-?\d+")
_HEX_BYTES = re.compile(r"([0-9a-f]{2})*", re.IGNORECASE)


class ComposerInputError(Exception):
    """A form value the Composer service would reject."""

    def __init__(self, field: str, message: str) -> None:
        super().__init__(f"{field}: {message}")
        self.field = field


def is_address(value: object) -> bool:
    """Shape check used by the client. Not a base58 checksum."""

    return isinstance(value, str) and _ADDRESS.fullmatch(value.strip()) is not None


def _is_object(value: object) -> bool:
    return isinstance(value, dict)


def _is_field(value: object) -> bool:
    return _is_object(value) and isinstance(value.get("name"), str) and "type" in value


def _defined_name(defined: object) -> str:
    if isinstance(defined, str):
        return defined
    if _is_object(defined) and isinstance(defined.get("name"), str):
        return defined["name"]
    return ""


def type_label(idl_type: IdlType) -> str:
    if isinstance(idl_type, str):
        return "pubkey" if idl_type == "publicKey" else idl_type
    if not _is_object(idl_type):
        return "unknown"
    if "option" in idl_type:
        return f"Option<{type_label(idl_type['option'])}>"
    if "coption" in idl_type:
        return f"COption<{type_label(idl_type['coption'])}>"
    if "vec" in idl_type:
        return f"Vec<{type_label(idl_type['vec'])}>"
    if "array" in idl_type and isinstance(idl_type["array"], list):
        length = idl_type["array"][1]
        shown = "N" if _is_object(length) else length
        return f"[{type_label(idl_type['array'][0])}; {shown}]"
    if "defined" in idl_type:
        return _defined_name(idl_type["defined"]) or "defined"
    if "generic" in idl_type:
        return str(idl_type["generic"])
    return "unknown"


def find_type_def(idl: Mapping[str, Any] | None, name: str) -> dict[str, Any] | None:
    if not idl or not name:
        return None
    for item in idl.get("types") or []:
        if isinstance(item, dict) and item.get("name") == name:
            return item
    for account in idl.get("accounts") or []:
        if isinstance(account, dict) and account.get("name") == name and account.get("type"):
            return {"name": account["name"], "type": account["type"]}
    return None


@dataclass(frozen=True)
class EnumVariant:
    name: str
    named: tuple[tuple[str, FieldModel], ...] | None = None
    tuple_fields: tuple[FieldModel, ...] | None = None


@dataclass(frozen=True)
class FieldModel:
    kind: str
    label: str
    signed: bool = False
    bits: int = 0
    inner: FieldModel | None = None
    length: int = 0
    fields: tuple[tuple[str, FieldModel], ...] = ()
    items: tuple[FieldModel, ...] = ()
    variants: tuple[EnumVariant, ...] = ()


def describe_type(idl_type: IdlType, idl: Mapping[str, Any] | None = None, depth: int = 0) -> FieldModel:
    label = type_label(idl_type)
    if depth > 8:
        return FieldModel(kind="raw", label=label)
    if isinstance(idl_type, str):
        match = _INT.fullmatch(idl_type)
        if match:
            return FieldModel(
                kind="int",
                label=label,
                signed=match.group(1) == "i",
                bits=int(match.group(2)),
            )
        if idl_type in ("f32", "f64"):
            return FieldModel(kind="float", label=label)
        if idl_type == "bool":
            return FieldModel(kind="bool", label=label)
        if idl_type == "string":
            return FieldModel(kind="string", label=label)
        if idl_type in ("pubkey", "publicKey"):
            return FieldModel(kind="pubkey", label="pubkey")
        if idl_type == "bytes":
            return FieldModel(kind="bytes", label=label)
        return FieldModel(kind="raw", label=label)
    if not _is_object(idl_type):
        return FieldModel(kind="raw", label=label)
    if "option" in idl_type or "coption" in idl_type:
        inner = idl_type["option"] if "option" in idl_type else idl_type["coption"]
        return FieldModel(kind="option", label=label, inner=describe_type(inner, idl, depth + 1))
    if "vec" in idl_type:
        return FieldModel(kind="vec", label=label, inner=describe_type(idl_type["vec"], idl, depth + 1))
    if "array" in idl_type and isinstance(idl_type["array"], list):
        length = idl_type["array"][1]
        if isinstance(length, int) and not isinstance(length, bool):
            return FieldModel(
                kind="array",
                label=label,
                inner=describe_type(idl_type["array"][0], idl, depth + 1),
                length=min(length, 512),
            )
    if "defined" in idl_type:
        defined = idl_type["defined"]
        if _is_object(defined) and isinstance(defined.get("generics"), list) and defined["generics"]:
            return FieldModel(kind="raw", label=label)
        definition = find_type_def(idl, _defined_name(defined))
        if definition is None:
            return FieldModel(kind="raw", label=label)
        body = definition.get("type") or {}
        kind = body.get("kind")
        fields = body.get("fields") or []
        if kind == "struct":
            if fields and all(_is_field(item) for item in fields):
                return FieldModel(
                    kind="struct",
                    label=label,
                    fields=tuple(
                        (item["name"], describe_type(item["type"], idl, depth + 1)) for item in fields
                    ),
                )
            return FieldModel(
                kind="tuple",
                label=label,
                items=tuple(describe_type(item, idl, depth + 1) for item in fields),
            )
        if kind == "enum":
            variants: list[EnumVariant] = []
            for variant in body.get("variants") or []:
                variant_fields = variant.get("fields") or []
                if not variant_fields:
                    variants.append(EnumVariant(name=variant["name"]))
                elif all(_is_field(item) for item in variant_fields):
                    variants.append(
                        EnumVariant(
                            name=variant["name"],
                            named=tuple(
                                (item["name"], describe_type(item["type"], idl, depth + 1))
                                for item in variant_fields
                            ),
                        )
                    )
                else:
                    variants.append(
                        EnumVariant(
                            name=variant["name"],
                            tuple_fields=tuple(
                                describe_type(item, idl, depth + 1) for item in variant_fields
                            ),
                        )
                    )
            return FieldModel(kind="enum", label=label, variants=tuple(variants))
        if kind == "type" and body.get("alias") is not None:
            return describe_type(body["alias"], idl, depth + 1)
        return FieldModel(kind="raw", label=label)
    return FieldModel(kind="raw", label=label)


def is_scalar_model(model: FieldModel) -> bool:
    return model.kind in {"int", "float", "bool", "string", "pubkey"}


def default_value(model: FieldModel) -> Json:
    if model.kind == "bool":
        return False
    if model.kind == "option":
        return None
    if model.kind == "vec":
        return []
    if model.kind == "array":
        assert model.inner is not None
        return [default_value(model.inner) for _ in range(model.length)]
    if model.kind == "struct":
        return {name: default_value(child) for name, child in model.fields}
    if model.kind == "tuple":
        return [default_value(item) for item in model.items]
    if model.kind == "enum":
        if not model.variants:
            return None
        variant = model.variants[0]
        if variant.named is not None:
            return {variant.name: {name: default_value(child) for name, child in variant.named}}
        if variant.tuple_fields is not None:
            return {variant.name: [default_value(item) for item in variant.tuple_fields]}
        return variant.name
    if model.kind == "bytes":
        return []
    return ""


def _int_error(model: FieldModel, value: str) -> str | None:
    if _WHOLE.fullmatch(value) is None:
        return f"{model.label} must be a whole number"
    number = int(value)
    if model.signed:
        minimum = -(2 ** (model.bits - 1))
        maximum = 2 ** (model.bits - 1) - 1
    else:
        minimum = 0
        maximum = 2**model.bits - 1
    if number < minimum or number > maximum:
        return f"{model.label} must be between {minimum} and {maximum}"
    return None


def normalize_value(model: FieldModel, value: Json, path: str = "value") -> Json:
    """Turn an editor value into the JSON the Composer service expects."""

    def fail(message: str) -> None:
        raise ComposerInputError(path, message)

    if model.kind == "int":
        if isinstance(value, bool):
            text = ""
        elif isinstance(value, int):
            text = str(value)
        elif isinstance(value, str):
            text = value.strip().replace("_", "")
        else:
            text = ""
        if text == "":
            fail(f"enter {model.label}")
        error = _int_error(model, text)
        if error:
            fail(error)
        return int(text) if model.bits <= 32 else text
    if model.kind == "float":
        if isinstance(value, bool) or (isinstance(value, str) and value.strip() == ""):
            fail(f"{model.label} must be a number")
        try:
            number = float(value)
        except (TypeError, ValueError):
            fail(f"{model.label} must be a number")
        if number != number or number in (float("inf"), float("-inf")):
            fail(f"{model.label} must be a number")
        return number
    if model.kind == "bool":
        if isinstance(value, bool):
            return value
        text = str(value).strip().lower()
        if text in {"true", "1", "yes"}:
            return True
        if text in {"false", "0", "no", ""}:
            return False
        fail("must be true or false")
    if model.kind == "string":
        return value if isinstance(value, str) else str(value if value is not None else "")
    if model.kind == "pubkey":
        text = value.strip() if isinstance(value, str) else ""
        if not is_address(text):
            fail("must be a base58 public key")
        return text
    if model.kind == "bytes":
        if isinstance(value, list):
            if not all(isinstance(item, int) and not isinstance(item, bool) and 0 <= item <= 255 for item in value):
                fail("bytes must be 0–255")
            return value
        text = str(value if value is not None else "").strip()
        if text.lower().startswith("0x"):
            text = text[2:]
        if _HEX_BYTES.fullmatch(text) is None:
            fail("enter bytes as hex or a JSON array")
        return [int(text[index : index + 2], 16) for index in range(0, len(text), 2)]
    if model.kind == "option":
        assert model.inner is not None
        if value is None or value == "":
            return None
        return normalize_value(model.inner, value, path)
    if model.kind == "vec":
        assert model.inner is not None
        if not isinstance(value, list):
            fail("must be a list")
        return [normalize_value(model.inner, item, f"{path}[{index}]") for index, item in enumerate(value)]
    if model.kind == "array":
        assert model.inner is not None
        if not isinstance(value, list) or len(value) != model.length:
            fail(f"must have exactly {model.length} items")
        return [normalize_value(model.inner, item, f"{path}[{index}]") for index, item in enumerate(value)]
    if model.kind == "struct":
        if not _is_object(value):
            fail("must be an object")
        return {
            name: normalize_value(child, value.get(name), f"{path}.{name}") for name, child in model.fields
        }
    if model.kind == "tuple":
        if not isinstance(value, list) or len(value) != len(model.items):
            fail(f"must be a list of {len(model.items)}")
        return [normalize_value(item, value[index], f"{path}[{index}]") for index, item in enumerate(model.items)]
    if model.kind == "enum":
        if isinstance(value, str):
            name = value
            inner = None
        elif _is_object(value) and len(value) == 1:
            name = next(iter(value))
            inner = value[name]
        else:
            name = ""
            inner = None
        variant = next((item for item in model.variants if item.name == name), None)
        if variant is None:
            variant = next((item for item in model.variants if item.name.lower() == name.lower()), None)
        if variant is None:
            choices = ", ".join(item.name for item in model.variants)
            fail(f"choose one of {choices}")
        assert variant is not None
        if variant.named is not None:
            if not _is_object(inner):
                fail(f"{variant.name} needs its fields")
            return {
                variant.name: {
                    field_name: normalize_value(child, inner.get(field_name), f"{path}.{variant.name}.{field_name}")
                    for field_name, child in variant.named
                }
            }
        if variant.tuple_fields is not None:
            if not isinstance(inner, list) or len(inner) != len(variant.tuple_fields):
                fail(f"{variant.name} needs {len(variant.tuple_fields)} values")
            return {
                variant.name: [
                    normalize_value(item, inner[index], f"{path}.{variant.name}[{index}]")
                    for index, item in enumerate(variant.tuple_fields)
                ]
            }
        return variant.name
    return value


def parse_arg_text(model: FieldModel, raw: str) -> Json:
    if is_scalar_model(model):
        if model.kind == "bool":
            return False if raw.strip() == "" else raw
        return raw
    if model.kind == "option" and raw.strip() == "":
        return None
    if model.kind == "bytes" and not raw.strip().startswith("["):
        return raw
    return json.loads(raw)


def arg_text_of(model: FieldModel, value: Json) -> str:
    if is_scalar_model(model):
        if isinstance(value, bool):
            return str(value)
        return "" if value is None else str(value)
    if model.kind == "option" and value is None:
        return ""
    return json.dumps(value)


def loose_json(raw: str) -> Json:
    """JSON when the text is an object, array, bool, or safe integer; otherwise the text."""

    text = raw.strip()
    if text == "":
        return ""
    if _WHOLE.fullmatch(text):
        number = int(text)
        if -(2**53) < number < 2**53:
            return number
        return text
    if text.startswith(("{", "[")) or text in {"true", "false", "null"}:
        try:
            return json.loads(text)
        except json.JSONDecodeError:
            return raw
    return raw


def coerce_args(
    defs: list[Mapping[str, Any]],
    raw: Mapping[str, str],
    idl: Mapping[str, Any] | None = None,
) -> tuple[dict[str, Json], dict[str, str]]:
    value: dict[str, Json] = {}
    errors: dict[str, str] = {}
    for definition in defs:
        model = describe_type(definition["type"], idl)
        text = raw.get(definition["name"], "")
        if definition.get("optional") and text.strip() == "":
            continue
        try:
            if model.kind == "raw":
                value[definition["name"]] = loose_json(text)
                continue
            parsed: Json
            if text == "" and not is_scalar_model(model) and model.kind != "option":
                parsed = default_value(model)
            else:
                parsed = parse_arg_text(model, text)
            value[definition["name"]] = normalize_value(model, parsed, definition["name"])
        except ComposerInputError as error:
            errors[definition["name"]] = str(error)[len(error.field) + 2 :]
        except Exception as error:
            if error.__class__.__name__ == "JSONDecodeError":
                errors[definition["name"]] = "not valid JSON"
            else:
                errors[definition["name"]] = str(error)
    return value, errors
