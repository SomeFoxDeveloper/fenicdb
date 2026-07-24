import time
import redis
import multiprocessing
import os

def benchmark_process(target_requests, pipeline_size, process_id):
    r = redis.Redis(host='localhost', port=6379, db=0)
    p = r.pipeline(transaction=False)
    
    # Prepare pipeline
    for _ in range(pipeline_size):
        p.get('foo')
    
    batches = target_requests // pipeline_size
    start = time.time()
    
    for _ in range(batches):
        try:
            p.execute()
        except Exception as e:
            print(f"Error in process {process_id}: {e}")
            break
            
    duration = time.time() - start
    rps = target_requests / duration
    return rps

def run_benchmark():
    # Configuration
    TOTAL_REQUESTS = 2_000_000
    PROCESSES = 8  # Number of parallel python processes
    PIPELINE_SIZE = 100
    
    requests_per_process = TOTAL_REQUESTS // PROCESSES
    
    print(f"=== FenicDB Python Benchmark ===")
    print(f"Processes: {PROCESSES}")
    print(f"Pipeline size: {PIPELINE_SIZE}")
    print(f"Total requests: {TOTAL_REQUESTS}")
    print("Starting...")
    
    # Setup data
    r = redis.Redis(host='localhost', port=6379, db=0)
    r.set('foo', 'bar')
    
    pool = multiprocessing.Pool(processes=PROCESSES)
    start_time = time.time()
    
    results = []
    for i in range(PROCESSES):
        results.append(pool.apply_async(benchmark_process, (requests_per_process, PIPELINE_SIZE, i)))
        
    pool.close()
    pool.join()
    
    total_time = time.time() - start_time
    
    # Calculate total RPS
    total_rps = sum(res.get() for res in results)
    
    print(f"\nResults:")
    print(f"Total Time: {total_time:.2f}s")
    print(f"Total Throughput: {total_rps:,.2f} requests/second")

if __name__ == '__main__':
    run_benchmark()
