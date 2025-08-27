# Job 4 – Brent Crude Oil
from cme_common import run_product_job
if __name__ == "__main__":
    run_product_job("brent-crude-oil", max_dates=30)