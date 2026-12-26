import great_expectations as gx


def validate(df, min_len=1):
    """Contrôles Great Expectations sur les données qui entrent dans Silver."""
    context = gx.get_context(mode="ephemeral")
    asset = context.sources.add_spark("spark").add_dataframe_asset("reviews")
    context.add_or_update_expectation_suite("silver")
    v = context.get_validator(
        batch_request=asset.build_batch_request(dataframe=df),
        expectation_suite_name="silver")
    checks = [
        ("user_id non nul", v.expect_column_values_to_not_be_null("user_id")),
        ("parent_asin non nul", v.expect_column_values_to_not_be_null("parent_asin")),
        ("rating non nul", v.expect_column_values_to_not_be_null("rating")),
        ("rating entre 1 et 5", v.expect_column_values_to_be_between("rating", 1, 5)),
        ("date non nulle", v.expect_column_values_to_not_be_null("review_ts")),
        ("texte non vide", v.expect_column_value_lengths_to_be_between("review_text", min_value=min_len)),
    ]
    return [(name, bool(r.success), int(r.result.get("unexpected_count", 0)))
            for name, r in checks]
