from dlt.destinations.sql_jobs import SqlMergeFollowupJob


def test_dedup_select_aliases_direct_source_table() -> None:
    sql = SqlMergeFollowupJob.gen_select_from_dedup_sql(
        "`project`.`dataset`.`scenarios`",
        ["`id`"],
        ["`id`", "`scenarios`"],
    )

    assert "FROM `project`.`dataset`.`scenarios` AS _dlt_source" in sql


def test_dedup_select_keeps_existing_derived_table_alias() -> None:
    sql = SqlMergeFollowupJob.gen_select_from_dedup_sql(
        "(SELECT * FROM `project`.`dataset`.`scenarios`) AS _dlt_merge_source",
        ["`id`"],
        ["`id`", "`scenarios`"],
    )

    assert "FROM (SELECT * FROM `project`.`dataset`.`scenarios`) AS _dlt_merge_source" in sql
    assert "_dlt_merge_source AS _dlt_source" not in sql
