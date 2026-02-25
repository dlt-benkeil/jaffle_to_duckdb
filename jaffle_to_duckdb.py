import dlt
import os
from dlt.sources.helpers.rest_client import RESTClient
from dlt.sources.helpers.rest_client.paginators import HeaderLinkPaginator

os.environ["DATA_WRITER__BUFFER_MAX_ITEMS"] = "5000" #1000 - bad; 5000 - better
os.environ["NORMALIZE__DATA_WRITER__FILE_MAX_ITEMS"] = "100000"
os.environ["NORMALIZE__WORKERS"] = "3" #no improvement
os.environ["EXTRACT__WORKERS"] = "3" #little improvement
os.environ["LOAD__WORKERS"] = "3" #significant improvement

@dlt.source
def jaffle_shop_source():

    client = RESTClient(
        base_url="https://jaffle-shop.scalevector.ai/api/v1/",
        paginator=HeaderLinkPaginator()
    )
    

    @dlt.resource(name="customers", parallelized=True)
    def jaffle_customers():
        for page in client.paginate("customers"):
            yield page

    @dlt.resource(name="orders", parallelized=True)
    def jaffle_orders():
        for page in client.paginate("orders"):
            yield page

    @dlt.resource(name="products", parallelized=True)
    def jaffle_products():
        for page in client.paginate("products"):
            yield page

    return jaffle_customers, jaffle_orders, jaffle_products


pipeline = dlt.pipeline(
    pipeline_name = "jaffle_shop_pipeline",
    destination = "duckdb",
    dataset_name = "jaffle_shop",
)

pipeline.extract(jaffle_shop_source())
pipeline.normalize()
pipeline.load()

print(pipeline.last_trace)

#Ungrouped resources      - Total time: 00:04.04.26 (E 00:03.32.75, N 00:00:13.36, L 00:00:18.13)
# + Grouped resources     - Total time: 00:03.48.49 (E 00:03.18.13, N 00:00:13.37, L 00:00:16.98)
# + parallelized TRUE     - Total time: 00:04.01.96 (E 00:03.30.17, N 00:00:13.39, L 00:00:18.39)
# + Buffer 1000           - Total time: 00:04.08.51 (E 00:03.38.27, N 00:00:13.46, L 00:00:16.77)
# + Buffer 5000,Workers 2 - Total time: 00:03.44.27 (E 00:03.13.60, N 00:00:13.35, L 00:00:17.82)
# Everything              - Total time: 00:03.43.81 (E 00:03.14.70, N 00:00:13.32, L 00:00:15.78)
