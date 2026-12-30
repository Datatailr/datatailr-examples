"""Read the sample from a separate Datatailr workflow."""

from datatailr import task

from arctic_service.arctic_client import ArcticClient


@task()
def verify_versions():
    from polars.testing import assert_frame_equal

    from arctic_service import sample

    client = ArcticClient()
    prices = sample.prices()
    for version, expected in enumerate((prices[: sample.SPLIT], prices)):
        actual = client.read_polars(sample.LIBRARY, sample.SYMBOL, version=version)
        assert_frame_equal(actual, expected)
        print(f"Verified {len(actual)} rows at version {version}")


@task()
def expire_live():
    from arctic_service.settings import live_libraries

    print(ArcticClient().retain_live(apply=True, libraries=live_libraries()))
