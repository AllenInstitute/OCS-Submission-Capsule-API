"""Build OCS submission commands from fastq samples and workflow templates."""

import pandas as pd

from ..workflow.stages import JOB_STAGES, Stage

COMMAND_CONFIG_BY_STAGE = {
    Stage.ALIGNMENT: ("alignment_command_configs", "alignment"),
    Stage.POST_ALIGNMENT: ("post_alignment_command_configs", "post-alignment"),
}

JOB_RECORD_FIELDS = (
    "should_execute",
    "library_prep_unconfigured",
    "command_args",
    "command",
    "spacing",
    "demand_id",
    "submission_success",
    "error_message",
    "executed_at",
)

COMMAND_RECORD_COLUMNS = [
    "fastq_name",
    "study_set",
    "load_name",
    "library_prep_method_name",
    "organism_common_name",
    "batch_name_from_vendor",
    "modality",
    *(stage.fastq_status_column for stage in Stage),
    "force_submission",
    "processing_queue",
    "dry_run",
    "notify_email",
    *(f"{stage.ocs_stage_name}_{field}" for stage in JOB_STAGES for field in JOB_RECORD_FIELDS),
]

UNCONFIGURED_LIBRARY_PREP_COLUMNS = [f"{stage.ocs_stage_name}_library_prep_unconfigured" for stage in JOB_STAGES]


def _combined_stage_status(statuses: pd.Series, complete_statuses: list[str]) -> str:
    """Return the load-level status used to decide whether a command should run."""
    if statuses.isin(complete_statuses).all():
        return statuses.iloc[0]
    if statuses.eq("IN_PROGRESS").any():
        return "IN_PROGRESS"
    return "NOT COMPLETED"


def unconfigured_library_prep_fastq_names(ocs_job_commands_df: pd.DataFrame) -> list[str]:
    """
    Return the names of fastq samples skipped because their library prep has no command.

    The log and summary email report these fastq sample names.
    """
    unconfigured = ocs_job_commands_df[UNCONFIGURED_LIBRARY_PREP_COLUMNS].any(axis=1)
    return ocs_job_commands_df.loc[unconfigured, "fastq_name"].tolist()


def select_command_config(
    config: dict,
    modality: str,
    stage: Stage,
    library_prep_method_name: str,
    organism_common_name: str,
) -> dict | None:
    """
    Return the first command template matching a fastq sample's stage, library prep, and organism.

    Parameters:
    config: The OCS workflow configuration.
    modality: The modality (RTX, MTX, RFX) to look up templates for.
    stage: The OCS stage to look up templates for.
    library_prep_method_name: The sample's library prep method.
    organism_common_name: The sample's organism.

    Returns:
    Return the command template, or ``None`` when the library prep has no command for the stage.
    Raise ``ValueError`` when the library prep has no command for the organism.
    """
    workflow = config["workflows"][modality]
    command_config_field, command_config_label = COMMAND_CONFIG_BY_STAGE[stage]
    command_configs = workflow[command_config_field]

    library_prep_is_listed = False
    for command_config in command_configs:
        try:
            match = command_config["match"]
            library_preps = match["library_preps"]
        except KeyError as error:
            raise KeyError("library_preps not listed in the config file") from error

        if library_prep_method_name not in library_preps:
            continue
        library_prep_is_listed = True

        # An omitted organism list matches every organism.
        organisms = match.get("organisms")
        if organisms is None or organism_common_name in organisms:
            return command_config

    if library_prep_is_listed:
        raise ValueError(
            f"No {modality} {command_config_label} command config found for {library_prep_method_name} "
            f"and organism {organism_common_name}"
        )
    return None


def select_reference_name(
    config: dict,
    modality: str,
    organism_common_name: str,
    library_prep_method_name: str,
) -> str:
    """Return the reference name for an organism, modality, and library prep."""
    organism_references = config["references"][organism_common_name]
    if modality in organism_references:
        reference_config = organism_references[modality]
        reference_config_key = modality
    elif "all" in organism_references:
        reference_config = organism_references["all"]
        reference_config_key = "all"
    else:
        raise KeyError(
            f"No reference for organism {organism_common_name!r} with modality {modality!r}: "
            f"expected a {modality!r} or 'all' entry in "
            f"config['references'][{organism_common_name!r}], "
            f"found keys {sorted(organism_references)}"
        )

    if isinstance(reference_config, str):
        return reference_config

    try:
        references_by_library_prep = reference_config["library_preps"]
    except (KeyError, TypeError) as error:
        raise KeyError(
            f"Reference config for organism {organism_common_name!r} and modality "
            f"{reference_config_key!r} must be a reference name or contain a 'library_preps' mapping"
        ) from error

    try:
        return references_by_library_prep[library_prep_method_name]
    except (KeyError, TypeError) as error:
        raise KeyError(
            f"No reference for organism {organism_common_name!r}, modality {modality!r}, "
            f"and library prep {library_prep_method_name!r}"
        ) from error


def build_ocs_command_args(
    config: dict,
    fastq_record,
    modality: str,
    email: str,
    command_template: dict,
    use_fastq_names: bool = False,
    processing_queue: str = "NORMAL",
) -> tuple[list[str], int]:
    """
    Build a command for one fastq sample from a command template.

    Parameters:
    config: The OCS workflow configuration.
    fastq_record: The fastq sample whose metadata is substituted into the command.
    modality: The modality used to look up the reference genome.
    email: The notification email address for OCS.
    command_template: The base command, arguments, and wait time from the config.
    use_fastq_names: Whether to use fastq sample names instead of load names in commands.
    processing_queue: The OCS execution priority.

    Returns:
    Return command arguments and the wait time before the next command. Raise an error when
    the sample has no configured reference.
    """
    library_prep_method_name = fastq_record.library_prep_method_name
    organism_common_name = fastq_record.organism_common_name
    chemistry_by_library_prep = config["chemistry_by_library_prep"]
    probe_sets_by_organism = config["probe_sets_by_organism"]
    probe_set_config = probe_sets_by_organism.get(organism_common_name, {})
    probe_set = (
        probe_set_config if isinstance(probe_set_config, str) else probe_set_config.get(library_prep_method_name, "")
    )
    reference_name = select_reference_name(
        config=config,
        modality=modality,
        organism_common_name=organism_common_name,
        library_prep_method_name=library_prep_method_name,
    )
    command_template_field_values = {
        "reference_name": reference_name,
        "load_name": fastq_record.load_name,
        "email": email,
        "chemistry": chemistry_by_library_prep.get(library_prep_method_name, ""),
        "probe_set": probe_set,
        "execution_vcpus": command_template.get("execution_vcpus", ""),
    }

    command_args = list(command_template["command"])
    for argument in command_template["arguments"]:
        if use_fastq_names and argument["flag"] == "--load-names":
            command_args.extend(["--fastq-names", fastq_record.fastq_name])
            continue
        command_args.append(argument["flag"].format(**command_template_field_values))
        if "value" in argument:
            command_args.append(argument["value"].format(**command_template_field_values))
    command_args.extend(["--execution-priority", processing_queue])
    return command_args, command_template["spacing"]


def build_alignment_job_command_record(
    fastq_record,
    modality: str,
    config: dict,
    email: str,
    force_submission: str | None,
    use_fastq_names: bool = False,
    processing_queue: str = "NORMAL",
) -> dict:
    """
    Create an alignment command only after fastq sample ingest is complete.

    Skip the command when alignment is complete or in progress, unless the user forces alignment.

    Parameters:
    fastq_record: The fastq sample and its ingest and alignment statuses.
    modality: The modality used to pick the alignment template.
    config: The OCS workflow configuration.
    email: The notification email address for OCS.
    force_submission: Set to "alignment" to run alignment even if it would normally be skipped.
    use_fastq_names: Whether to use fastq sample names instead of load names in commands.
    processing_queue: The OCS execution priority.

    Returns:
    Return alignment fields for one manifest row. Leave command fields empty when alignment is
    skipped. Set ``align_library_prep_unconfigured`` when the library prep has no command.
    """
    ingest_complete_statuses = config["status_mappings"]["ingest_complete"]
    align_complete_statuses = config["status_mappings"]["alignment_complete"]

    ingest_status = fastq_record.ingest_status
    align_status = fastq_record.align_status

    should_execute = False
    library_prep_unconfigured = False
    command_args = None
    spacing = None

    if ingest_status in ingest_complete_statuses and (
        force_submission == "alignment"
        or (align_status not in align_complete_statuses and align_status != "IN_PROGRESS")
    ):
        should_execute = True

    if should_execute:
        align_command_config = select_command_config(
            config=config,
            modality=modality,
            stage=Stage.ALIGNMENT,
            library_prep_method_name=fastq_record.library_prep_method_name,
            organism_common_name=fastq_record.organism_common_name,
        )
        if align_command_config is None:
            should_execute = False
            library_prep_unconfigured = True
        else:
            command_args, spacing = build_ocs_command_args(
                config=config,
                fastq_record=fastq_record,
                modality=modality,
                email=email,
                command_template=align_command_config,
                use_fastq_names=use_fastq_names,
                processing_queue=processing_queue,
            )

    return {
        "align_should_execute": should_execute,
        "align_library_prep_unconfigured": library_prep_unconfigured,
        "align_command_args": command_args,
        "align_command": " ".join(command_args) if command_args else None,
        "align_spacing": spacing,
        "align_demand_id": None,
        "align_submission_success": None,
        "align_error_message": None,
        "align_executed_at": None,
    }


def build_post_alignment_job_command_record(
    fastq_record,
    modality: str,
    config: dict,
    email: str,
    force_submission: str | None,
    alignment_should_execute: bool,
    use_fastq_names: bool = False,
    processing_queue: str = "NORMAL",
) -> dict:
    """
    Build a post-alignment command only after alignment is complete.

    Parameters:
    fastq_record: The fastq sample and its alignment and post-alignment statuses.
    modality: The modality used to pick the post-alignment template.
    config: The OCS workflow configuration.
    email: The notification email address for OCS.
    force_submission: Set to "post-alignment" to run post-alignment even if it would normally
        be skipped.
    alignment_should_execute: Whether alignment is scheduled in the same pass.
    use_fastq_names: Whether to use fastq sample names instead of load names in commands.
    processing_queue: The OCS execution priority.

    Returns:
    Return post-alignment fields for one manifest row. Leave command fields empty when
    post-alignment is skipped. Set ``postalign_library_prep_unconfigured`` when the library prep
    has no command.
    """
    align_complete_statuses = config["status_mappings"]["alignment_complete"]
    postalign_complete_statuses = config["status_mappings"]["post_alignment_complete"]

    align_status = fastq_record.align_status
    postalign_status = fastq_record.postalign_status

    should_execute = False
    library_prep_unconfigured = False
    command_args = None
    spacing = None

    if (
        not alignment_should_execute
        and align_status in align_complete_statuses
        and (
            force_submission == "post-alignment"
            or (postalign_status not in postalign_complete_statuses and postalign_status != "IN_PROGRESS")
        )
    ):
        should_execute = True
        postalign_template = select_command_config(
            config=config,
            modality=modality,
            stage=Stage.POST_ALIGNMENT,
            library_prep_method_name=fastq_record.library_prep_method_name,
            organism_common_name=fastq_record.organism_common_name,
        )
        if postalign_template is None:
            should_execute = False
            library_prep_unconfigured = True
        else:
            command_args, spacing = build_ocs_command_args(
                config=config,
                fastq_record=fastq_record,
                modality=modality,
                email=email,
                command_template=postalign_template,
                use_fastq_names=use_fastq_names,
                processing_queue=processing_queue,
            )

    return {
        "postalign_should_execute": should_execute,
        "postalign_library_prep_unconfigured": library_prep_unconfigured,
        "postalign_command_args": command_args,
        "postalign_command": " ".join(command_args) if command_args else None,
        "postalign_spacing": spacing,
        "postalign_demand_id": None,
        "postalign_submission_success": None,
        "postalign_error_message": None,
        "postalign_executed_at": None,
    }


def build_ocs_job_submission_command(
    fastq_records_df: pd.DataFrame,
    modality: str,
    config: dict,
    email: str,
    force_submission: str | None,
    dry_run: bool,
    use_fastq_names: bool = False,
    group_by_load_name: bool = False,
    processing_queue: str = "NORMAL",
) -> pd.DataFrame:
    """
    Build the submission manifest with one row per fastq sample or requested load.

    Parameters:
    fastq_records_df: A dataframe of fastq samples, one row per sample.
    modality: The modality to use when building commands.
    config: The OCS workflow configuration.
    email: The notification email address recorded on each row.
    force_submission: Optionally force alignment or post-alignment to run.
    dry_run: Whether this run is a dry run (recorded on each row).
    use_fastq_names: Whether to use fastq sample names instead of load names in commands.
    group_by_load_name: Whether the fastq samples in each load should produce one command per load.
    processing_queue: The OCS execution priority recorded on each row.

    Returns:
    A dataframe ready for submission, with one row per fastq sample or requested load.
    """
    command_row_list = []
    if group_by_load_name:
        fastq_record_groups = (group for _, group in fastq_records_df.groupby("load_name", sort=False))
    else:
        fastq_record_groups = (
            fastq_records_df.iloc[position : position + 1] for position in range(len(fastq_records_df))
        )

    for fastq_record_group in fastq_record_groups:
        if group_by_load_name:
            representative_position = next(
                (
                    position
                    for position, batch_name in enumerate(fastq_record_group["batch_name_from_vendor"])
                    if str(batch_name).startswith(modality)
                ),
                0,
            )
            ordered_positions = [representative_position] + [
                position for position in range(len(fastq_record_group)) if position != representative_position
            ]
            ordered_group = fastq_record_group.iloc[ordered_positions]
            command_record = ordered_group.iloc[0].copy()
            manifest_fastq_name = " | ".join(ordered_group["fastq_name"].astype(str))
            manifest_library_prep = " | ".join(ordered_group["library_prep_method_name"].astype(str))
            status_mappings = config["status_mappings"]
            command_record["ingest_status"] = _combined_stage_status(
                fastq_record_group["ingest_status"], status_mappings["ingest_complete"]
            )
            command_record["align_status"] = _combined_stage_status(
                fastq_record_group["align_status"], status_mappings["alignment_complete"]
            )
            command_record["postalign_status"] = _combined_stage_status(
                fastq_record_group["postalign_status"], status_mappings["post_alignment_complete"]
            )
        else:
            command_record = fastq_record_group.iloc[0].copy()
            manifest_fastq_name = command_record.fastq_name
            manifest_library_prep = command_record.library_prep_method_name

        alignment_record = build_alignment_job_command_record(
            fastq_record=command_record,
            modality=modality,
            config=config,
            email=email,
            force_submission=force_submission,
            use_fastq_names=use_fastq_names,
            processing_queue=processing_queue,
        )

        postalign_record = build_post_alignment_job_command_record(
            fastq_record=command_record,
            modality=modality,
            config=config,
            email=email,
            force_submission=force_submission,
            alignment_should_execute=alignment_record["align_should_execute"],
            use_fastq_names=use_fastq_names,
            processing_queue=processing_queue,
        )

        shared_record = {
            "fastq_name": manifest_fastq_name,
            "study_set": command_record.study_set,
            "load_name": command_record.load_name,
            "library_prep_method_name": manifest_library_prep,
            "organism_common_name": command_record.organism_common_name,
            "batch_name_from_vendor": command_record.batch_name_from_vendor,
            "modality": modality,
            "ingest_status": command_record.ingest_status,
            "align_status": command_record.align_status,
            "postalign_status": command_record.postalign_status,
            "force_submission": force_submission,
            "processing_queue": processing_queue,
            "dry_run": dry_run,
            "notify_email": email,
        }

        command_row_list.append({**shared_record, **alignment_record, **postalign_record})

    return pd.DataFrame(command_row_list, columns=COMMAND_RECORD_COLUMNS)
