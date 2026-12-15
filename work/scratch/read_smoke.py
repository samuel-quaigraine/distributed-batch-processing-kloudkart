import sys; sys.path.insert(0, "/home/jovyan/work/jobs"); sys.path.insert(0, "/home/jovyan/work/jobs/profiling")
import config, readers
s = config.spark_session("phase1_read_smoke"); s.sparkContext.setLogLevel("ERROR")
root = config.dataset_dir("dev")
for name, df in [("click_old", readers.clickstream(s, root, "old")), ("click_new", readers.clickstream(s, root, "new")),
                 ("orders", readers.orders(s, root)), ("products", readers.products(s, root)),
                 ("promotions", readers.promotions(s, root)), ("corrections", readers.corrections(s, root))]:
    print(name, df.count(), df.limit(1).collect()[0].asDict())
