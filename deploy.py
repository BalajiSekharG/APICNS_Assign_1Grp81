"""Deploy the pipeline to Prefect (Cloud) with a schedule that runs every 2 minutes.

Default mode (`serve`): registers the deployment in Prefect Cloud and keeps a local
process running that executes each scheduled run. Leave it running during the demo.

Work-pool mode (`--work-pool NAME --source GIT_URL`): registers a deployment that pulls
code from your Git repo and runs on a Prefect work pool (e.g. a Prefect Managed pool),
so no local process is required.
"""
import argparse
from datetime import timedelta

from churn_pipeline import config
from churn_pipeline.flows import churn_data_pipeline

TAGS = ["dataops", "churn", "assignment"]
PARAMS = {"refresh_data": False, "imputation_strategy": "median", "normalization_method": "minmax"}


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--name", default=config.DEPLOYMENT_NAME)
    p.add_argument("--cron", help="Use a cron schedule instead of the 2-minute interval, e.g. '*/2 * * * *'")
    p.add_argument("--work-pool", help="Deploy to this work pool instead of serving locally")
    p.add_argument("--source", help="Git URL of this repo (required with --work-pool)")
    p.add_argument("--branch", default="main")
    a = p.parse_args()

    schedule = {"cron": a.cron} if a.cron else {"interval": timedelta(seconds=config.SCHEDULE_INTERVAL_SECONDS)}

    if a.work_pool:
        if not a.source:
            p.error("--source is required with --work-pool")
        from prefect.runner.storage import GitRepository

        churn_data_pipeline.from_source(
            source=GitRepository(url=a.source, branch=a.branch),
            entrypoint="churn_pipeline/flows.py:churn_data_pipeline",
        ).deploy(
            name=a.name, work_pool_name=a.work_pool, tags=TAGS, parameters=PARAMS,
            job_variables={"pip_packages": ["pandas", "scikit-learn", "matplotlib", "seaborn",
                                            "scipy", "tabulate", "requests"]},
            **schedule,
        )
    else:
        churn_data_pipeline.serve(name=a.name, tags=TAGS, parameters=PARAMS,
                                  description="Runs pre-processing + EDA every 2 minutes", **schedule)


if __name__ == "__main__":
    main()
