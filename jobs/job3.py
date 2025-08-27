# Job 3 – Natural Gas (Henry Hub)
from cme_common import run_product_job
if __name__ == "__main__":
    run_product_job("natural-gas", max_dates=30)