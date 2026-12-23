import pandas as pd
import pytest
from pandas.testing import assert_frame_equal

from ocs_submission.commands.builder import (
    COMMAND_RECORD_COLUMNS,
    build_alignment_job_command_record,
    build_ocs_command_args,
    build_ocs_job_submission_command,
    build_post_alignment_job_command_record,
    select_command_config,
    unconfigured_library_prep_fastq_names,
)
from ocs_submission.workflow.stages import Stage

EMAIL = "BICore@alleninstitute.org"
EXPECTED_ALIGNMENT_COMMAND_ARGS = [
    "ocs",
    "fastqs",
    "align",
    "tenx-arc",
    "--reference-names",
    "mouse_mtx_ref",
    "--load-names",
    "3492_A01",
    "--notify",
    EMAIL,
    "--execution-priority",
    "NORMAL",
]
EXPECTED_POSTALIGN_COMMAND_ARGS = [
    "ocs",
    "fastqs",
    "postalign",
    "tenx-arc",
    "--asset-name",
    "10x_multiome_qc",
    "--load-names",
    "3492_A01",
    "--execution-priority",
    "NORMAL",
]


def _command_config(
    name: str,
    library_preps: list[str],
    organisms: list[str] | None = None,
    command: list[str] | None = None,
    arguments: list[dict] | None = None,
    spacing: int = 1,
) -> dict:
    match = {"library_preps": library_preps}
    if organisms is not None:
        match["organisms"] = organisms

    return {
        "name": name,
        "match": match,
        "command": command or ["ocs"],
        "arguments": arguments or [],
        "spacing": spacing,
    }


def _expected_manifest_row(
    fastq_name: str = "NW-MX32013-2",
    align_should_execute: bool = False,
    align_library_prep_unconfigured: bool = False,
    align_command_args: list[str] | None = None,
    align_spacing: int | None = None,
    postalign_should_execute: bool = False,
    postalign_library_prep_unconfigured: bool = False,
    postalign_command_args: list[str] | None = None,
    postalign_spacing: int | None = None,
) -> dict:
    return {
        "fastq_name": fastq_name,
        "study_set": "MG_MethDev+MultiomeGEMX_pilot",
        "load_name": "3492_A01",
        "library_prep_method_name": "10xMultX_GEX",
        "organism_common_name": "mouse",
        "batch_name_from_vendor": "MTX-32013",
        "modality": "MTX",
        "ingest_status": "INGEST_COMPLETE",
        "align_status": "NOT COMPLETED",
        "postalign_status": "NOT COMPLETED",
        "force_submission": None,
        "processing_queue": "NORMAL",
        "dry_run": True,
        "notify_email": EMAIL,
        "align_should_execute": align_should_execute,
        "align_library_prep_unconfigured": align_library_prep_unconfigured,
        "align_command_args": align_command_args,
        "align_command": " ".join(align_command_args) if align_command_args else None,
        "align_spacing": align_spacing,
        "align_demand_id": None,
        "align_submission_success": None,
        "align_error_message": None,
        "align_executed_at": None,
        "postalign_should_execute": postalign_should_execute,
        "postalign_library_prep_unconfigured": postalign_library_prep_unconfigured,
        "postalign_command_args": postalign_command_args,
        "postalign_command": " ".join(postalign_command_args) if postalign_command_args else None,
        "postalign_spacing": postalign_spacing,
        "postalign_demand_id": None,
        "postalign_submission_success": None,
        "postalign_error_message": None,
        "postalign_executed_at": None,
    }


def _assert_job_not_scheduled(result: dict, stage_prefix: str) -> None:
    assert result[f"{stage_prefix}_command_args"] is None
    assert result[f"{stage_prefix}_command"] is None
    assert result[f"{stage_prefix}_spacing"] is None


@pytest.mark.parametrize(
    "stage, command_config_field",
    [
        pytest.param(Stage.ALIGNMENT, "alignment_command_configs", id="alignment"),
        pytest.param(Stage.POST_ALIGNMENT, "post_alignment_command_configs", id="post_alignment"),
    ],
)
def test_select_command_config_returns_first_matching_config(config, stage, command_config_field):
    config["workflows"]["MTX"][command_config_field] = [
        _command_config("first", ["10xRSeq_Mult"]),
        _command_config("second", ["10xRSeq_Mult"]),
    ]

    selected = select_command_config(
        config=config,
        modality="MTX",
        stage=stage,
        library_prep_method_name="10xRSeq_Mult",
        organism_common_name="mouse",
    )

    assert selected["name"] == "first"


def test_select_command_config_matches_any_organism_when_organisms_is_omitted(config):
    selected = select_command_config(
        config=config,
        modality="MTX",
        stage=Stage.ALIGNMENT,
        library_prep_method_name="10xRSeq_Mult",
        organism_common_name="human",
    )

    assert selected["name"] == "default"


def test_select_command_config_skips_configs_restricted_to_other_organisms(config):
    config["workflows"]["MTX"]["post_alignment_command_configs"] = [
        _command_config("human", ["10xRSeq_Mult"], organisms=["human"]),
        _command_config("mouse", ["10xRSeq_Mult"], organisms=["mouse"]),
    ]

    selected = select_command_config(
        config=config,
        modality="MTX",
        stage=Stage.POST_ALIGNMENT,
        library_prep_method_name="10xRSeq_Mult",
        organism_common_name="mouse",
    )

    assert selected["name"] == "mouse"


@pytest.mark.parametrize(
    "stage",
    [
        pytest.param(Stage.ALIGNMENT, id="alignment"),
        pytest.param(Stage.POST_ALIGNMENT, id="post_alignment"),
    ],
)
def test_select_command_config_returns_none_for_unlisted_library_prep(config, stage):
    selected = select_command_config(
        config=config,
        modality="MTX",
        stage=stage,
        library_prep_method_name="UNSUPPORTED_PREP",
        organism_common_name="mouse",
    )

    assert selected is None


@pytest.mark.parametrize("missing_field", ["match", "library_preps"])
def test_select_command_config_reports_missing_library_preps_config(config, missing_field):
    command_config = config["workflows"]["MTX"]["alignment_command_configs"][0]
    if missing_field == "match":
        del command_config["match"]
    else:
        del command_config["match"]["library_preps"]

    with pytest.raises(KeyError, match="library_preps not listed in the config file"):
        select_command_config(
            config=config,
            modality="MTX",
            stage=Stage.ALIGNMENT,
            library_prep_method_name="10xRSeq_Mult",
            organism_common_name="mouse",
        )


def test_select_post_alignment_config_rejects_unmatched_organism(config):
    config["workflows"]["MTX"]["post_alignment_command_configs"] = [
        _command_config("mouse", ["10xRSeq_Mult"], organisms=["mouse"])
    ]

    with pytest.raises(ValueError, match="No MTX post-alignment command config found .* organism rat"):
        select_command_config(
            config=config,
            modality="MTX",
            stage=Stage.POST_ALIGNMENT,
            library_prep_method_name="10xRSeq_Mult",
            organism_common_name="rat",
        )


def test_build_ocs_command_args_renders_template_values(config, make_fastq_record):
    template = {
        **config["workflows"]["MTX"]["alignment_command_configs"][0],
        "arguments": config["workflows"]["MTX"]["alignment_command_configs"][0]["arguments"]
        + [{"flag": "--addopts", "value": "--chemistry {chemistry}"}],
    }
    record = make_fastq_record(library_prep_method_name="10xRSeq_Mult")

    command_args, spacing = build_ocs_command_args(
        config=config,
        fastq_record=record,
        modality="MTX",
        email=EMAIL,
        command_template=template,
    )

    assert command_args == [
        *EXPECTED_ALIGNMENT_COMMAND_ARGS[:-2],
        "--addopts",
        "--chemistry ARC-v1",
        "--execution-priority",
        "NORMAL",
    ]
    assert spacing == 180


def test_build_ocs_command_args_uses_fastq_name_when_requested(config, make_fastq_record):
    template = config["workflows"]["MTX"]["alignment_command_configs"][0]
    record = make_fastq_record()

    command_args, _ = build_ocs_command_args(
        config=config,
        fastq_record=record,
        modality="RTX",
        email=EMAIL,
        command_template=template,
        use_fastq_names=True,
    )

    assert "--load-names" not in command_args
    assert command_args[command_args.index("--fastq-names") + 1] == "NW-MX32013-2"


def test_build_ocs_command_args_renders_probe_set_execution_vcpus_and_valueless_flags(config, make_fastq_record):
    template = _command_config(
        name="cellflex",
        library_preps=["10xV4_FX16"],
        command=["ocs"],
        arguments=[
            {"flag": "--probe-set", "value": "{probe_set}"},
            {"flag": "--execution-vcpus", "value": "{execution_vcpus}"},
            {"flag": "--no-value"},
        ],
        spacing=60,
    )
    template["execution_vcpus"] = 180
    record = make_fastq_record(library_prep_method_name="10xV4_FX16")

    command_args, spacing = build_ocs_command_args(
        config=config,
        fastq_record=record,
        modality="MTX",
        email=EMAIL,
        command_template=template,
    )

    assert command_args == [
        "ocs",
        "--probe-set",
        "mouse_probe_set",
        "--execution-vcpus",
        "180",
        "--no-value",
        "--execution-priority",
        "NORMAL",
    ]
    assert spacing == 60


def test_build_ocs_command_args_uses_shared_organism_probe_set(config, make_fastq_record):
    config["probe_sets_by_organism"]["human"] = "human_probe_set"
    template = _command_config(
        name="cellflex",
        library_preps=["10xV4_FX16"],
        command=["ocs"],
        arguments=[{"flag": "--probe-set", "value": "{probe_set}"}],
    )
    record = make_fastq_record(
        organism_common_name="human",
        library_prep_method_name="10xV4_FX16",
    )

    command_args, _ = build_ocs_command_args(
        config=config,
        fastq_record=record,
        modality="MTX",
        email=EMAIL,
        command_template=template,
    )

    assert command_args == ["ocs", "--probe-set", "human_probe_set", "--execution-priority", "NORMAL"]


def test_build_ocs_command_args_uses_empty_values_for_unknown_chemistry_and_probe_set(config, make_fastq_record):
    template = {
        **config["workflows"]["MTX"]["alignment_command_configs"][0],
        "arguments": [
            {"flag": "--chemistry", "value": "{chemistry}"},
            {"flag": "--probe-set", "value": "{probe_set}"},
        ],
    }
    record = make_fastq_record(library_prep_method_name="10xMultX_GEX")

    command_args, _ = build_ocs_command_args(
        config=config,
        fastq_record=record,
        modality="MTX",
        email=EMAIL,
        command_template=template,
    )

    assert command_args == [
        "ocs",
        "fastqs",
        "align",
        "tenx-arc",
        "--chemistry",
        "",
        "--probe-set",
        "",
        "--execution-priority",
        "NORMAL",
    ]


def test_build_ocs_command_args_uses_all_reference_fallback(config, make_fastq_record):
    record = make_fastq_record(organism_common_name="human")
    template = config["workflows"]["MTX"]["alignment_command_configs"][0]

    command_args, _ = build_ocs_command_args(
        config=config,
        fastq_record=record,
        modality="MTX",
        email=EMAIL,
        command_template=template,
    )

    assert command_args[command_args.index("--reference-names") + 1] == "human_all_ref"


@pytest.mark.parametrize(
    "library_prep_method_name, expected_reference_name",
    [
        pytest.param("10xRSeq_Mult", "mouse_mtx_ref", id="existing_prep"),
        pytest.param("10xV4", "mouse_mtx_v4_ref", id="new_prep"),
    ],
)
def test_build_ocs_command_args_uses_library_prep_specific_reference(
    config,
    make_fastq_record,
    library_prep_method_name,
    expected_reference_name,
):
    config["references"]["mouse"]["MTX"] = {
        "library_preps": {
            "10xRSeq_Mult": "mouse_mtx_ref",
            "10xV4": "mouse_mtx_v4_ref",
        }
    }
    record = make_fastq_record(library_prep_method_name=library_prep_method_name)
    template = config["workflows"]["MTX"]["alignment_command_configs"][0]

    command_args, _ = build_ocs_command_args(
        config=config,
        fastq_record=record,
        modality="MTX",
        email=EMAIL,
        command_template=template,
    )

    assert command_args[command_args.index("--reference-names") + 1] == expected_reference_name


def test_build_ocs_command_args_requires_library_prep_specific_reference(config, make_fastq_record):
    config["references"]["mouse"]["MTX"] = {
        "library_preps": {
            "another_prep": "mouse_other_ref",
        }
    }
    record = make_fastq_record(library_prep_method_name="10xRSeq_Mult")
    template = config["workflows"]["MTX"]["alignment_command_configs"][0]

    with pytest.raises(
        KeyError,
        match="No reference for organism 'mouse', modality 'MTX', and library prep '10xRSeq_Mult'",
    ):
        build_ocs_command_args(
            config=config,
            fastq_record=record,
            modality="MTX",
            email=EMAIL,
            command_template=template,
        )


def test_build_ocs_command_args_requires_valid_library_prep_reference_mapping(config, make_fastq_record):
    config["references"]["mouse"]["MTX"] = {}
    record = make_fastq_record(library_prep_method_name="10xRSeq_Mult")
    template = config["workflows"]["MTX"]["alignment_command_configs"][0]

    with pytest.raises(KeyError, match="must be a reference name or contain a 'library_preps' mapping"):
        build_ocs_command_args(
            config=config,
            fastq_record=record,
            modality="MTX",
            email=EMAIL,
            command_template=template,
        )


def test_build_ocs_command_args_requires_matching_reference(config, make_fastq_record):
    record = make_fastq_record(organism_common_name="mouse")
    template = config["workflows"]["MTX"]["alignment_command_configs"][0]

    with pytest.raises(KeyError, match="No reference for organism 'mouse'"):
        build_ocs_command_args(
            config=config,
            fastq_record=record,
            modality="RFX",
            email=EMAIL,
            command_template=template,
        )


def test_build_ocs_command_args_requires_known_organism_reference(config, make_fastq_record):
    record = make_fastq_record(organism_common_name="rat")
    template = config["workflows"]["MTX"]["alignment_command_configs"][0]

    with pytest.raises(KeyError, match="rat"):
        build_ocs_command_args(
            config=config,
            fastq_record=record,
            modality="MTX",
            email=EMAIL,
            command_template=template,
        )


@pytest.mark.parametrize(
    "ingest_status, align_status, force_submission, should_execute",
    [
        pytest.param("INGEST_COMPLETE", "NOT COMPLETED", None, True, id="ingested-and-not-aligned"),
        pytest.param("NOT COMPLETED", "NOT COMPLETED", None, False, id="ingest-not-complete"),
        pytest.param("INGEST_COMPLETE", "COMPLETED", None, False, id="alignment-complete"),
        pytest.param("INGEST_COMPLETE", "IN_PROGRESS", None, False, id="alignment-in-progress"),
        pytest.param("INGEST_COMPLETE", "COMPLETED", "alignment", True, id="force-alignment"),
        pytest.param("NOT COMPLETED", "NOT COMPLETED", "alignment", False, id="force-does-not-bypass-ingest"),
    ],
)
def test_alignment_submission_decision(
    config,
    make_fastq_record,
    ingest_status,
    align_status,
    force_submission,
    should_execute,
):
    record = make_fastq_record(ingest_status=ingest_status, align_status=align_status)

    result = build_alignment_job_command_record(
        fastq_record=record,
        modality="MTX",
        config=config,
        email=EMAIL,
        force_submission=force_submission,
    )

    assert result["align_should_execute"] is should_execute
    if should_execute:
        assert result["align_command_args"] == EXPECTED_ALIGNMENT_COMMAND_ARGS
        assert result["align_command"] == " ".join(EXPECTED_ALIGNMENT_COMMAND_ARGS)
        assert result["align_spacing"] == 180
    else:
        _assert_job_not_scheduled(result, "align")


def test_alignment_skips_unconfigured_library_prep(config, make_fastq_record):
    record = make_fastq_record(library_prep_method_name="unsupported_prep")

    result = build_alignment_job_command_record(
        fastq_record=record,
        modality="MTX",
        config=config,
        email=EMAIL,
        force_submission=None,
    )

    assert result["align_should_execute"] is False
    assert result["align_library_prep_unconfigured"] is True
    _assert_job_not_scheduled(result, "align")


@pytest.mark.parametrize(
    "align_status, postalign_status, alignment_should_execute, force_submission, should_execute",
    [
        pytest.param("COMPLETED", "NOT COMPLETED", False, None, True, id="aligned-and-not-postaligned"),
        pytest.param("COMPLETED", "COMPLETED [OLD]", False, None, True, id="old-postalignment-status"),
        pytest.param("NOT COMPLETED", "NOT COMPLETED", False, None, False, id="alignment-not-complete"),
        pytest.param("COMPLETED", "NOT COMPLETED", True, None, False, id="alignment-scheduled-this-pass"),
        pytest.param("COMPLETED", "COMPLETED", False, None, False, id="postalignment-complete"),
        pytest.param("COMPLETED", "IN_PROGRESS", False, None, False, id="postalignment-in-progress"),
        pytest.param("COMPLETED", "COMPLETED", False, "post-alignment", True, id="force-postalignment"),
    ],
)
def test_post_alignment_submission_decision(
    config,
    make_fastq_record,
    align_status,
    postalign_status,
    alignment_should_execute,
    force_submission,
    should_execute,
):
    record = make_fastq_record(
        align_status=align_status,
        postalign_status=postalign_status,
    )

    result = build_post_alignment_job_command_record(
        fastq_record=record,
        modality="MTX",
        config=config,
        email=EMAIL,
        force_submission=force_submission,
        alignment_should_execute=alignment_should_execute,
    )

    assert result["postalign_should_execute"] is should_execute
    if should_execute:
        assert result["postalign_command_args"] == EXPECTED_POSTALIGN_COMMAND_ARGS
        assert result["postalign_command"] == " ".join(EXPECTED_POSTALIGN_COMMAND_ARGS)
        assert result["postalign_spacing"] == 60
    else:
        _assert_job_not_scheduled(result, "postalign")


def test_post_alignment_skips_unconfigured_library_prep(config, make_fastq_record):
    record = make_fastq_record(
        align_status="COMPLETED",
        postalign_status="NOT COMPLETED",
        library_prep_method_name="unsupported_prep",
    )

    result = build_post_alignment_job_command_record(
        fastq_record=record,
        modality="MTX",
        config=config,
        email=EMAIL,
        force_submission=None,
        alignment_should_execute=False,
    )

    assert result["postalign_should_execute"] is False
    assert result["postalign_library_prep_unconfigured"] is True
    _assert_job_not_scheduled(result, "postalign")


@pytest.mark.parametrize(
    "align_status, postalign_status, alignment_should_execute",
    [
        pytest.param("NOT COMPLETED", "NOT COMPLETED", False, id="alignment-not-complete"),
        pytest.param("COMPLETED", "NOT COMPLETED", True, id="alignment-scheduled-this-pass"),
        pytest.param("COMPLETED", "COMPLETED", False, id="postalignment-complete"),
        pytest.param("COMPLETED", "IN_PROGRESS", False, id="postalignment-in-progress"),
    ],
)
def test_post_alignment_does_not_require_matching_library_prep_when_not_scheduled(
    config,
    make_fastq_record,
    align_status,
    postalign_status,
    alignment_should_execute,
):
    record = make_fastq_record(
        align_status=align_status,
        postalign_status=postalign_status,
        library_prep_method_name="unsupported_prep",
    )

    result = build_post_alignment_job_command_record(
        fastq_record=record,
        modality="MTX",
        config=config,
        email=EMAIL,
        force_submission=None,
        alignment_should_execute=alignment_should_execute,
    )

    assert result["postalign_should_execute"] is False
    _assert_job_not_scheduled(result, "postalign")


def test_build_ocs_job_submission_command_allows_alignment_without_post_alignment_config(config, make_fastq_record):
    config["workflows"]["MTX"]["alignment_command_configs"][0]["match"]["library_preps"].append("align_only_prep")
    record = make_fastq_record(library_prep_method_name="align_only_prep")

    result = build_ocs_job_submission_command(
        fastq_records_df=pd.DataFrame([vars(record)]),
        modality="MTX",
        config=config,
        email=EMAIL,
        force_submission=None,
        dry_run=True,
    )

    assert result.at[0, "align_should_execute"]
    assert not result.at[0, "postalign_should_execute"]
    assert result.at[0, "align_command_args"] == EXPECTED_ALIGNMENT_COMMAND_ARGS
    assert result.at[0, "postalign_command_args"] is None


def test_build_ocs_job_submission_command_allows_forced_alignment_without_post_alignment_config(
    config,
    make_fastq_record,
):
    config["workflows"]["MTX"]["alignment_command_configs"][0]["match"]["library_preps"].append("align_only_prep")
    record = make_fastq_record(
        align_status="COMPLETED",
        postalign_status="NOT COMPLETED",
        library_prep_method_name="align_only_prep",
    )

    result = build_ocs_job_submission_command(
        fastq_records_df=pd.DataFrame([vars(record)]),
        modality="MTX",
        config=config,
        email=EMAIL,
        force_submission="alignment",
        dry_run=True,
    )

    assert result.at[0, "align_should_execute"]
    assert not result.at[0, "postalign_should_execute"]
    assert result.at[0, "align_command_args"] == EXPECTED_ALIGNMENT_COMMAND_ARGS
    assert result.at[0, "postalign_command_args"] is None


def test_build_ocs_job_submission_command_returns_expected_manifest_row(config, make_fastq_record):
    record = make_fastq_record(organism_common_name="mouse")

    result = build_ocs_job_submission_command(
        fastq_records_df=pd.DataFrame([vars(record)]),
        modality="MTX",
        config=config,
        email=EMAIL,
        force_submission=None,
        dry_run=True,
    )

    expected = pd.DataFrame(
        [
            _expected_manifest_row(
                align_should_execute=True,
                align_command_args=EXPECTED_ALIGNMENT_COMMAND_ARGS,
                align_spacing=180,
            )
        ],
        columns=COMMAND_RECORD_COLUMNS,
    )

    assert_frame_equal(result, expected)


def test_build_ocs_job_submission_command_can_schedule_post_alignment(config, make_fastq_record):
    record = make_fastq_record(align_status="COMPLETED", postalign_status="NOT COMPLETED")

    result = build_ocs_job_submission_command(
        fastq_records_df=pd.DataFrame([vars(record)]),
        modality="MTX",
        config=config,
        email=EMAIL,
        force_submission=None,
        dry_run=True,
    )

    expected = pd.DataFrame(
        [
            {
                **_expected_manifest_row(
                    postalign_should_execute=True,
                    postalign_command_args=EXPECTED_POSTALIGN_COMMAND_ARGS,
                    postalign_spacing=60,
                ),
                "align_status": "COMPLETED",
            }
        ],
        columns=COMMAND_RECORD_COLUMNS,
    )

    assert_frame_equal(result, expected)


@pytest.mark.parametrize(
    "processing_queue",
    [
        pytest.param("LOW", id="low"),
        pytest.param("NORMAL", id="normal"),
        pytest.param("HIGH", id="high"),
    ],
)
@pytest.mark.parametrize(
    "align_status, stage",
    [
        pytest.param("NOT COMPLETED", "align", id="alignment"),
        pytest.param("COMPLETED", "postalign", id="post_alignment"),
    ],
)
def test__build_ocs_job_submission_command__records_processing_queue(
    config, make_fastq_record, processing_queue, align_status, stage
):
    """Build each MTX stage command with the selected queue and record it in the manifest."""
    record = make_fastq_record(align_status=align_status)

    result = build_ocs_job_submission_command(
        fastq_records_df=pd.DataFrame([vars(record)]),
        modality="MTX",
        config=config,
        email=EMAIL,
        force_submission=None,
        dry_run=True,
        processing_queue=processing_queue,
    )

    assert result.at[0, f"{stage}_should_execute"]
    other_stage = "postalign" if stage == "align" else "align"
    assert not result.at[0, f"{other_stage}_should_execute"]
    assert result.at[0, "processing_queue"] == processing_queue
    assert result.at[0, f"{stage}_command_args"][-2:] == ["--execution-priority", processing_queue]
    assert result.at[0, f"{stage}_command"].endswith(f"--execution-priority {processing_queue}")


def test_build_ocs_job_submission_command_handles_mixed_rows(config, make_fastq_record):
    records = [
        make_fastq_record(fastq_name="needs-align"),
        make_fastq_record(
            fastq_name="needs-postalign",
            align_status="COMPLETED",
            postalign_status="NOT COMPLETED",
        ),
    ]

    result = build_ocs_job_submission_command(
        fastq_records_df=pd.DataFrame([vars(record) for record in records]),
        modality="MTX",
        config=config,
        email=EMAIL,
        force_submission=None,
        dry_run=True,
    )

    expected = pd.DataFrame(
        [
            _expected_manifest_row(
                fastq_name="needs-align",
                align_should_execute=True,
                align_command_args=EXPECTED_ALIGNMENT_COMMAND_ARGS,
                align_spacing=180,
            ),
            {
                **_expected_manifest_row(
                    fastq_name="needs-postalign",
                    postalign_should_execute=True,
                    postalign_command_args=EXPECTED_POSTALIGN_COMMAND_ARGS,
                    postalign_spacing=60,
                ),
                "align_status": "COMPLETED",
            },
        ],
        columns=COMMAND_RECORD_COLUMNS,
    )

    assert_frame_equal(result, expected)


def test_build_ocs_job_submission_command_builds_one_forced_alignment_per_load(config, make_fastq_record):
    records = [
        make_fastq_record(fastq_name="NW-FX38012-1", load_name="3592-10_A01", align_status="COMPLETED"),
        make_fastq_record(fastq_name="NW-FX38025-2", load_name="3687-26_A01", align_status="COMPLETED"),
        make_fastq_record(fastq_name="NW-FX38025-3", load_name="3687-26_A01", align_status="COMPLETED"),
        make_fastq_record(fastq_name="NW-FX38025-4", load_name="3687-26_A01", align_status="COMPLETED"),
        make_fastq_record(fastq_name="NW-FX38025-5", load_name="3687-26_A01", align_status="COMPLETED"),
        make_fastq_record(fastq_name="NW-FX38026-1", load_name="3632-25_A02", align_status="COMPLETED"),
        make_fastq_record(fastq_name="NW-FX38026-2", load_name="3632-25_A02", align_status="COMPLETED"),
        make_fastq_record(fastq_name="NW-FX38026-3", load_name="3632-25_A02", align_status="COMPLETED"),
        make_fastq_record(fastq_name="NW-FX38026-4", load_name="3632-25_A02", align_status="COMPLETED"),
    ]

    result = build_ocs_job_submission_command(
        fastq_records_df=pd.DataFrame([vars(record) for record in records]),
        modality="MTX",
        config=config,
        email=EMAIL,
        force_submission="alignment",
        dry_run=True,
        group_by_load_name=True,
    )

    alignment_commands = result.loc[result["align_should_execute"], "align_command_args"]

    assert len(result) == 3
    assert len(alignment_commands) == 3
    assert [command[command.index("--load-names") + 1] for command in alignment_commands] == [
        "3592-10_A01",
        "3687-26_A01",
        "3632-25_A02",
    ]


def test_build_ocs_job_submission_command_uses_matching_modality_record_for_load(config, fastq_records):
    records = fastq_records[fastq_records["load_name"] == "3796_A01"]

    result = build_ocs_job_submission_command(
        fastq_records_df=records,
        modality="MTX",
        config=config,
        email=EMAIL,
        force_submission="alignment",
        dry_run=True,
        group_by_load_name=True,
    )

    assert len(result) == 1
    assert result.at[0, "fastq_name"] == "NW-MX32021-10 | NW-AT36021-10"
    assert result.at[0, "library_prep_method_name"] == "10xMultX_GEX | 10xMultX_ATAC"
    assert result.at[0, "batch_name_from_vendor"] == "MTX-32021"
    assert result.at[0, "align_should_execute"]
    assert not result.at[0, "align_library_prep_unconfigured"]
    assert "--load-names" in result.at[0, "align_command_args"]


def test_build_ocs_job_submission_command_requires_every_fastq_in_load_to_complete_ingest(
    config,
    make_fastq_record,
):
    records = [
        make_fastq_record(fastq_name="completed", ingest_status="COMPLETED", align_status="COMPLETED"),
        make_fastq_record(fastq_name="incomplete", ingest_status="NOT COMPLETED", align_status="COMPLETED"),
    ]

    result = build_ocs_job_submission_command(
        fastq_records_df=pd.DataFrame([vars(record) for record in records]),
        modality="MTX",
        config=config,
        email=EMAIL,
        force_submission="alignment",
        dry_run=True,
        group_by_load_name=True,
    )

    assert result["load_name"].tolist() == ["3492_A01"]
    assert not result.at[0, "align_should_execute"]
    assert result.at[0, "align_command_args"] is None


def test_build_ocs_job_submission_command_requires_every_fastq_in_load_to_complete_alignment(
    config,
    make_fastq_record,
):
    records = [
        make_fastq_record(
            fastq_name="blocked-completed",
            load_name="BLOCKED_LOAD",
            align_status="COMPLETED",
            postalign_status="NOT COMPLETED",
        ),
        make_fastq_record(
            fastq_name="blocked-incomplete",
            load_name="BLOCKED_LOAD",
            align_status="NOT COMPLETED",
            postalign_status="NOT COMPLETED",
        ),
        make_fastq_record(
            fastq_name="eligible-1",
            load_name="ELIGIBLE_LOAD",
            align_status="COMPLETED",
            postalign_status="NOT COMPLETED",
        ),
        make_fastq_record(
            fastq_name="eligible-2",
            load_name="ELIGIBLE_LOAD",
            align_status="COMPLETED",
            postalign_status="NOT COMPLETED",
        ),
    ]

    result = build_ocs_job_submission_command(
        fastq_records_df=pd.DataFrame([vars(record) for record in records]),
        modality="MTX",
        config=config,
        email=EMAIL,
        force_submission="post-alignment",
        dry_run=True,
        group_by_load_name=True,
    )

    assert result["load_name"].tolist() == ["BLOCKED_LOAD", "ELIGIBLE_LOAD"]
    assert not result.at[0, "postalign_should_execute"]
    assert result.at[0, "postalign_command_args"] is None
    assert result.at[1, "postalign_should_execute"]
    command = result.at[1, "postalign_command_args"]
    assert command[command.index("--load-names") + 1] == "ELIGIBLE_LOAD"


def test_build_ocs_job_submission_command_flags_unconfigured_library_prep(config, make_fastq_record):
    records = [
        make_fastq_record(fastq_name="configured"),
        make_fastq_record(fastq_name="unconfigured", library_prep_method_name="unsupported_prep"),
    ]

    result = build_ocs_job_submission_command(
        fastq_records_df=pd.DataFrame([vars(record) for record in records]),
        modality="MTX",
        config=config,
        email=EMAIL,
        force_submission=None,
        dry_run=True,
    )

    assert result.at[0, "align_should_execute"]
    assert not result.at[0, "align_library_prep_unconfigured"]
    assert not result.at[1, "align_should_execute"]
    assert result.at[1, "align_library_prep_unconfigured"]
    assert unconfigured_library_prep_fastq_names(result) == ["unconfigured"]


def test_unconfigured_library_prep_fastq_names_empty_when_all_configured(config, make_fastq_record):
    result = build_ocs_job_submission_command(
        fastq_records_df=pd.DataFrame([vars(make_fastq_record())]),
        modality="MTX",
        config=config,
        email=EMAIL,
        force_submission=None,
        dry_run=True,
    )

    assert unconfigured_library_prep_fastq_names(result) == []


def test_build_ocs_job_submission_command_returns_empty_manifest_with_schema(config, fastq_records):
    result = build_ocs_job_submission_command(
        fastq_records_df=fastq_records.iloc[:0],
        modality="MTX",
        config=config,
        email=EMAIL,
        force_submission=None,
        dry_run=True,
    )

    expected = pd.DataFrame(columns=COMMAND_RECORD_COLUMNS)
    assert_frame_equal(result, expected)
