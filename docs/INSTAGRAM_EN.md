# Instagram draft

I built Concurrent Task Queue to make one question testable: what happens when producers are faster than workers?

The Go queue limits all admitted work, including delayed retries. The local demo shows a full queue, cooperative cancellation and a successful retry. The benchmark drives the same workers and records throughput, waiting time and saturation using synthetic jobs.

#GoLang #Concurrency #SoftwareEngineering #Backpressure #PerformanceTesting
