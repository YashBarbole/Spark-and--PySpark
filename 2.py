# concepts

#driver node- orchestrates the work, connected to manager and workers, distributes tasks to executors
#worker node- executes tasks assigned by driver, contains executors
#executor- runs individual tasks, has its own memory and CPU resources
#cluster manager- manages resources across the cluster, allocates resources to driver and workers
#spark context- entry point for Spark functionality, used to create RDDs and connect to the cluster 
#spark session- unified entry point for Spark functionality, replaces Spark context in newer versions, used for DataFrame and SQL operations    

#in driver node we have app master container which manages the application lifecycle and coordinates with the cluster manager
#in driver node AMC is installed
#in this we have pyspark main and jvm main and py4j 
#pyspark main is the entry point for Python code
#jvm main is the entry point for Java Virtual Machine
#py4j is the bridge between Python and JVM, allows Python to call Java code
#py4j gateway server runs in JVM and listens for requests from Python code  
#py4j gateway server handles communication between Python and JVM, ensuring that Python code can invoke Java methods and receive results correctly

#spark is written in scala
#python interacts with spark through py4j bridge which communicates with JVM running spark code

#jvm is responsible for scala code execution in Spark
# pyspark is responsible for Python code execution in Spark, interacts with JVM through py4j bridge

# the team added python wrapper on top of java to enable Python developers to interact with Spark without writing Scala code directly
# this allows Python developers to leverage Spark's distributed computing capabilities without needing to understand Scala or the JVM intricacies

#WORKER NODE
#has jvm to execute Scala code
# nowdays jvm are getting replaced by c++ for better performance and lower memory overhead


#databricks sets up spark cluster, driver node and worker nodes, manages cluster resources and job execution
#it provides a managed environment for running Spark applications, abstracts cluster management complexities from the user
#databricks also integrates with various data sources, provides collaborative notebooks, and offers optimized runtime for Spark
#it simplifies the process of deploying and managing Spark applications, allowing developers to focus on data processing and analytics rather than infrastructure management
#databricks provides features like auto-scaling, job scheduling, and monitoring to optimize Spark workloads




# spark session- unified entry point for Spark functionality, replaces Spark context in newer versions, used for DataFrame and SQL operations
# spark context- entry point for Spark functionality, used to create RDDs and connect to the cluster


# lazy evaluation and action - 
# lazy evaluation means Spark will not execute transformations immediately, it builds an execution plan instead
# action triggers the execution of the transformations and returns a result to the driver or writes data to an external storage
# this approach optimizes the execution by reducing unnecessary computations and enabling Spark to apply various optimizations before actual execution

# a spark job is creates when an action is called on a RDD or DataFrame
# it represents a complete computation that Spark needs to perform to produce the desired result
# a job is divided into stages based on shuffle boundaries, and each stage consists of tasks that are executed on the worker nodes
# Spark's DAG scheduler optimizes the execution plan and schedules tasks efficiently across the cluster
# each stage contains tasks that can be executed in parallel on different partitions of the data
# stages are separated by shuffle operations, which require data to be redistributed across the cluster
# understanding the job, stage, and task hierarchy is crucial for optimizing Spark applications and troubleshooting performance issues

#partitions-
#partitions are disttributed among diff executors and tasks for parallel processing
# we create logical partitions
#RDD- resilient distribited datasets, fundamental data structure in Spark, immutable and distributed across the cluster, supports fault-tolerant parallel processing
# it creates logical partitions and stores these partiotions in RDD
# RDD is collections of logical partitiosn , and RDD goes to executors
# each executor processes one or more partitions of the RDD in parallel, enabling distributed computation across the cluster

#how is it reseilient 
# RDD is resilient because it maintains lineage information, which is a record of the sequence of transformations used to build it
# if a partition of an RDD is lost due to node failure, Spark can recompute it using the lineage information from the original data and transformations
# this fault-tolerant mechanism ensures that RDDs can recover from failures without requiring replication of the entire dataset, providing efficient and reliable distributed computation

#layman langugage0-
# RDD is like a recipe for how to make your data
# it keeps track of all the steps needed to get the final result
# if something goes wrong and a piece of data is lost, Spark can follow the recipe to recreate it
# this way, you don't need to make extra copies of the data, and you can still recover from failures easily
# in simple terms, RDD remembers how it was created, so it can always rebuild lost pieces without extra storage overhead
# this makes RDDs highly reliable for distributed data processing, as they can recover from failures efficiently without duplicating the entire dataset
# in essence, RDDs provide a balance between fault tolerance and storage efficiency, allowing Spark to handle large-scale data processing reliably and effectively  

#key points to remember about RDDs:
# 1. Immutable: Once created, an RDD cannot be changed. Transformations create new RDDs.
# 2. Distributed: RDDs are split into partitions and distributed across the cluster for parallel processing.
# 3. Fault-tolerant: RDDs can recover lost data using lineage information without full replication.
# 4. Lazy evaluation: Transformations on RDDs are not executed immediately; they are computed only when an action is called.
# 5. In-memory computation: RDDs can be cached in memory for faster access, improving performance for iterative algorithms.
# 6. Lineage information: RDDs keep track of the sequence of transformations used to build them, enabling efficient recovery from failures.
# 7. Partitioning: RDDs are divided into logical partitions, which can be processed in parallel across the cluster, enhancing scalability and performance.
# 8. Transformations and Actions: RDDs support two types of operations - transformations (e.g., map, filter) that create new RDDs, and actions (e.g., collect, count) that trigger computation and return results to the driver program.
# 9. Caching and Persistence: RDDs can be explicitly cached or persisted in memory or on disk to optimize performance for iterative algorithms and repeated access patterns.
# 10. Narrow and Wide Dependencies: RDDs have dependencies between partitions, which can be narrow (one-to-one) or wide (one-to-many), affecting how data is shuffled and processed across the cluster.
# 11. Data Locality: Spark tries to schedule tasks on nodes where the data resides to minimize data transfer and improve performance.
# 12. Custom Partitioning: Users can define custom partitioning strategies to control how data is distributed across the cluster, optimizing performance for specific workloads.
# 13. Coalescing and Repartitioning: RDDs can be coalesced to reduce the number of partitions or repartitioned to increase them, helping to optimize resource utilization and performance.
# 14. Checkpointing: RDDs can be checkpointed to reliable storage to truncate lineage information and provide additional fault tolerance for long-running computations.
# 15. Actions Trigger Execution: RDD transformations are lazy, meaning they are not executed until an action (like collect, count, or save) is called, which triggers the actual computation.
# 16. Support for Complex Operations: RDDs support complex operations like joins, groupBy, and aggregations, enabling sophisticated data processing workflows.
# 17. Integration with Other Spark Components: RDDs can interoperate with DataFrames and Datasets, allowing flexible data processing and optimization opportunities within the Spark ecosystem.
# 18. Support for Multiple Data Sources: RDDs can be created from various data sources, including HDFS, local file systems, and external databases, providing versatility in handling diverse data inputs.
# 19. Interoperability with Machine Learning and Graph Processing: RDDs can be used as input for Spark's MLlib for machine learning tasks and GraphX for graph processing, enabling advanced analytics and data science workflows.
# 20. Support for User-defined Functions: RDDs allow the use of user-defined functions (UDFs) in transformations, providing flexibility to implement custom logic and complex data processing operations.
# 21. Support for Streaming Data: RDDs can be used in conjunction with Spark Streaming to process real-time data streams, enabling near real-time analytics and event-driven processing.
# 22. Support for Complex Data Types: RDDs can handle complex data types such as nested structures, arrays, and maps, allowing for flexible representation and manipulation of structured and semi-structured data.
# 23. Support for Custom Serialization: RDDs allow the use of custom serialization formats to optimize data transfer and storage, improving performance for specific workloads.
# 24. Support for Broadcast Variables: RDDs can leverage broadcast variables to efficiently share large read-only data across all nodes in the cluster, reducing communication overhead and improving performance.
# 25. Support for Accumulators: RDDs can use accumulators to perform distributed counters and sums, enabling efficient aggregation of information across tasks while maintaining fault tolerance.



VIT  |  07.12.2026 10:45:53  | 07.12.2026 21:16:03 |       11      | NOT OK | VITSISFDIIL1C1A |
| VIT  |  07.12.2026 11:05:00  | 07.12.2026 21:16:03 |       10      | NOT OK |  VITSIDIIBATCH1 |
| VIT  |  07.12.2026 10:59:44  | 07.12.2026 21:16:03 |       10      | NOT OK | VITSITCDIIL1C1A |
| VIT  |  07.12.2026 10:53:49  | 07.12.2026 21:16:03 |       10      | NOT OK | VITSIGCDIIL1C1A | 

VITSISFDIIL1C1A VITSIDIIBATCH1 VITSITCDIIL1C1A VITSIGCDIIL1C1A