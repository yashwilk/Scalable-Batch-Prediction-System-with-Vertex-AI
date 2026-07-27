def collect_validation_errors(
    total_rows: int,
    expected_rows: int,
    missing_order_ids: int,
    missing_customer_ids: int,
    missing_amounts: int,
    negative_amounts: int,
    negative_account_ages: int,
    invalid_decline_rates: int,
    duplicate_order_ids: int,
) -> list[str]:
    errors: list[str] = []

    if total_rows == 0:
        errors.append("Feature table contains zero rows.")

    if total_rows != expected_rows:
        errors.append("Feature row count mismatch.")

    if missing_order_ids > 0:
        errors.append("Missing order IDs.")

    if missing_customer_ids > 0:
        errors.append("Missing customer IDs.")

    if missing_amounts > 0:
        errors.append("Missing amounts.")

    if negative_amounts > 0:
        errors.append("Negative amounts.")

    if negative_account_ages > 0:
        errors.append("Negative account ages.")

    if invalid_decline_rates > 0:
        errors.append("Invalid decline rates.")

    if duplicate_order_ids > 0:
        errors.append("Duplicate order IDs.")

    return errors
