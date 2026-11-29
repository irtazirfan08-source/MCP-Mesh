from typing import Any, Dict, Optional, Tuple


class SchemaValidationError(Exception):

    def __init__(self, message: str, details: Optional[Dict[str, Any]] = None):
        super().__init__(message)
        self.details = details or {}


class ToolValidator:

    @staticmethod
    def validate_payload(
        schema: Dict[str, Any], payload: Dict[str, Any]
    ) -> Tuple[bool, Optional[str]]:
        if not isinstance(payload, dict):
            return False, "Payload must be a JSON object."

        properties = schema.get("properties", {})
        required_fields = schema.get("required", [])

        for field in required_fields:
            if field not in payload:
                return False, f"Missing required parameter: '{field}'"

        if schema.get("additionalProperties") is False:
            extra_keys = [key for key in payload if key not in properties]
            if extra_keys:
                return False, f"Unexpected parameter(s): {', '.join(extra_keys)}"

        type_map = {
            "string": str,
            "integer": int,
            "number": (int, float),
            "boolean": bool,
            "object": dict,
            "array": list,
        }

        for key, val in payload.items():
            if key in properties:
                expected_type_str = properties[key].get("type")
                expected_type = type_map.get(expected_type_str)
                if expected_type:
                    if expected_type_str in ("integer", "number") and isinstance(val, bool):
                        return (
                            False,
                            f"Type mismatch for '{key}': expected {expected_type_str}, got bool",
                        )
                    if not isinstance(val, expected_type):
                        return (
                            False,
                            f"Type mismatch for '{key}': expected {expected_type_str}, got"
                            f" {type(val).__name__}",
                        )

        return True, None