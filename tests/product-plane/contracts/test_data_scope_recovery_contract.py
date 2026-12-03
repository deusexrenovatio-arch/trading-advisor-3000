import json
from pathlib import Path

import pytest

from trading_advisor_3000.product_plane.contracts.schema_validation import (
    SchemaValidationError,
    load_schema,
    validate_schema,
)


def _contract(version):
    here = Path(__file__)
    name = f"data_scope_recovery.v{version}.json"
    schema = here.parents[3] / "src/trading_advisor_3000/product_plane/contracts/schemas" / name
    fixture = here.parents[1] / "fixtures/contracts" / name
    return load_schema(schema), json.loads(fixture.read_text())


@pytest.mark.parametrize("version", [1, 2])
def test_recovery_report_rejects_unknown_permission(version):
    schema, fixture = _contract(version)
    validate_schema(schema, fixture)
    with pytest.raises(SchemaValidationError):
        validate_schema(schema, {**fixture, "allow_unknown": True})
    with pytest.raises(SchemaValidationError):
        validate_schema(schema, {**fixture, "preserved_prefix_rows": 0})


def test_renewal_report_requires_its_version_and_exact_equivalence_contract():
    v1, _ = _contract(1)
    v2, fixture = _contract(2)
    with pytest.raises(SchemaValidationError):
        validate_schema(v1, fixture)
    equivalence = fixture.pop("effect_equivalence")
    with pytest.raises(SchemaValidationError):
        validate_schema(v2, fixture)
    for changed in ({"kind": "other"}, {"table_name": "canonical_bars"}):
        with pytest.raises(SchemaValidationError):
            validate_schema(v2, {**fixture, "effect_equivalence": {**equivalence, **changed}})
