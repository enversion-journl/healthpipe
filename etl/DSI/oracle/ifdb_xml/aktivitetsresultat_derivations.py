# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Pure derivations of the parsed AKTIVITETSRESULTAT rows, computed at unpack time.

Every value is computed by calling the function the FHIR builders call today,
with the same arguments, so the stored value is the value the builder would
compute. Only values that depend on nothing but the parser rows and the
parent's ``MODELLERINGSNAVN`` are derived here; anything that depends on
configuration, routing, lookups or FHIR typing stays in the builders.

Stored per row (``ElementDerivation``):

- ``sfi_code``/``sfi_status``: the Questionnaire/QR SFI code of an Element or
  Selektion row (``Questionnaire_IFDB._row_sfi_code``).
- ``sfi_datatype``: ``sfi_contract.infer_sfi_datatype`` of the row.
- ``is_sfi_datapoint``/``sfi_unit``/``sfi_path``: whether
  ``extract_sfi_datapoints`` emits a datapoint for the row, and that
  datapoint's unit and path. The extraction keeps no state across rows, so a
  one-row call gives the same datapoint as the call over the whole document.
- ``is_value_carrying``: ``Questionnaire_IFDB._is_value_carrying_row``.
- ``is_numeric_sfi``: ``observation_sfi_builder._is_numeric_sfi_row``.
- ``xml_diagnosis_code``: ``code_normalization.extract_xml_clinical_diagnosis_code``.
- ``value_tillaegskode``: ``sks_vaerdi_tillaegskoder.convert_value_tillaegskode``.

Stored per document: ``routing_glue._has_value_bearing_xml_rows``.
"""

from __future__ import annotations

from collections.abc import Sequence

from DSA.FHIR.Aktivitetsresultat.routing_glue import _has_value_bearing_xml_rows
from DSA.FHIR.Observation.observation_sfi_builder import _is_numeric_sfi_row
from DSA.FHIR.Questionnaire.Questionnaire_IFDB import _is_value_carrying_row, _row_sfi_code
from DSA.FHIR.utils.code_normalization import extract_xml_clinical_diagnosis_code
from DSA.FHIR.utils.ifdb.sfi_contract import infer_sfi_datatype
from DSA.FHIR.utils.ifdb.sfi_extraction import extract_sfi_datapoints
from DSA.FHIR.utils.ifdb.sks_vaerdi_tillaegskoder import convert_value_tillaegskode
from DSI.oracle.ifdb_xml.aktivitetsresultat_codec import DocumentDerivation, ElementDerivation
from DSI.oracle.ifdb_xml.aktivitetsresultat_parser import AktivitetsresultatRow

_SFI_ROW_TYPES = ("Element", "Selektion")


def derive_element(row: AktivitetsresultatRow, model_name: str | None) -> ElementDerivation:
    """The derivations of one parsed row under the parent's ``MODELLERINGSNAVN``."""
    sfi_code: str | None = None
    sfi_status: str | None = None
    if row.raekke_type in _SFI_ROW_TYPES:
        sfi_code, sfi_status = _row_sfi_code(row, model_name)
    sfi_datatype = infer_sfi_datatype(row.element_type, row.element_vaerdi)

    # The Observation builders pass the model name as ``str(...) if ... else None``.
    datapoints = extract_sfi_datapoints([row], model_name=str(model_name) if model_name else None)
    if len(datapoints) > 1:
        raise RuntimeError("extract_sfi_datapoints returned more than one datapoint for one row")
    datapoint = datapoints[0] if datapoints else None
    if datapoint is not None:
        expected_datatype = "coding" if row.raekke_type == "Selektion" else sfi_datatype
        if (datapoint.sfi_code, datapoint.sfi_status, datapoint.datatype) != (
            sfi_code,
            sfi_status,
            expected_datatype,
        ):
            raise RuntimeError(
                "SFI datapoint disagrees with the row's SFI code or datatype: "
                f"{(datapoint.sfi_code, datapoint.sfi_status, datapoint.datatype)!r} != "
                f"{(sfi_code, sfi_status, expected_datatype)!r}"
            )

    return ElementDerivation(
        sfi_code=sfi_code,
        sfi_status=sfi_status,
        sfi_datatype=sfi_datatype,
        is_sfi_datapoint=datapoint is not None,
        sfi_unit=datapoint.unit if datapoint is not None else None,
        sfi_path=datapoint.sfi_path if datapoint is not None else None,
        is_value_carrying=_is_value_carrying_row(row),
        is_numeric_sfi=_is_numeric_sfi_row(row),
        xml_diagnosis_code=extract_xml_clinical_diagnosis_code(
            element_navn=row.element_navn,
            element_kode=row.element_kode,
            element_vaerdi=row.element_vaerdi,
            element_original_kode=row.element_original_kode,
        ),
        value_tillaegskode=convert_value_tillaegskode(row.element_navn, row.element_vaerdi),
    )


def derive_document(
    rows: Sequence[AktivitetsresultatRow] | None, model_name: str | None
) -> DocumentDerivation:
    """The derivations of one parent's parsed rows (``None``/``[]`` give none)."""
    row_list = list(rows or ())
    return DocumentDerivation(
        model_name=model_name,
        has_value_bearing_rows=_has_value_bearing_xml_rows(row_list),
        elements=tuple(derive_element(row, model_name) for row in row_list),
    )
