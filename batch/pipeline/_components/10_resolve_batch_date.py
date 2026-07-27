from kfp import dsl


@dsl.component(
    base_image="python:3.11-slim",
)
def resolve_batch_date(
    requested_batch_date: str,
) -> str:
    """
    Resolve the date the pipeline should process.

    Accepts an explicit ISO date (YYYY-MM-DD) or the sentinel
    values "" / "RUNTIME_DATE", which resolve to yesterday (UTC).
    Returns the resolved ISO date string.
    """

    from datetime import datetime, timedelta, timezone

    sentinels = {"", "RUNTIME_DATE"}

    if requested_batch_date in sentinels:
        yesterday = (
            datetime.now(timezone.utc).date()
            - timedelta(days=1)
        )
        resolved_date = yesterday.isoformat()
    else:
        # Validate the supplied value is a real ISO date.
        parsed = datetime.strptime(
            requested_batch_date,
            "%Y-%m-%d",
        ).date()
        resolved_date = parsed.isoformat()

    print(f"Resolved batch date: {resolved_date}")

    return resolved_date
