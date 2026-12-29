"""Read the sample from a separate Datatailr workflow."""

import pandas as pd
from datatailr import task

from arctic_demo import sample
from arctic_demo.client import ArcticClient


@task()
def verify_versions():
    client = ArcticClient()
    for version, expected in enumerate((sample.prices().iloc[: sample.SPLIT], sample.prices())):
        actual = client.read(sample.LIBRARY, sample.SYMBOL, version=version)
        pd.testing.assert_frame_equal(actual, expected, check_freq=False)
        print(f"Verified {len(actual)} rows at version {version}")


@task()
def expire_live():
    from arctic_demo.settings import live_libraries

    print(ArcticClient().retain_live(apply=True, libraries=live_libraries()))
