#define _GNU_SOURCE  // Must come first, before any includes
#include "minispark.h"
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sched.h>   // For CPU_* macros and sched_getaffinity
#include <stdarg.h>  // For va_list, va_start, va_arg, va_end

// List of all RDDs created, for cleanup in MS_TearDown
typedef struct RDDNode {
    RDD* rdd;
    struct RDDNode* next;
} RDDNode;

RDDNode* all_rdds = NULL;

// List implementation
typedef struct ListNode {
    void* data;
    struct ListNode* next;
} ListNode;

struct List {
    int size;
    int computed;    // 0 if not computed, 1 if computed (for partitions only)
    ListNode* head;
    ListNode* tail;
    ListNode* current; // For iteration
};

// Function declarations for list operations
List* list_init(int size);
void list_add_elem(List* list, void* data);
void* list_get(List* list, int idx);
void list_seek_to_start(List* list);
void* list_next(List* list);
void list_free(List* list, int free_data);

// Working with metrics...
void print_formatted_metric(TaskMetric* metric, FILE* fp) {
  fprintf(fp, "RDD %p Part %d Trans %d -- creation %10jd.%06ld, scheduled %10jd.%06ld, execution (usec) %ld\n",
      metric->rdd, metric->pnum, metric->rdd->trans,
      metric->created.tv_sec, metric->created.tv_nsec / 1000,
      metric->scheduled.tv_sec, metric->scheduled.tv_nsec / 1000,
      metric->duration);
}

int max(int a, int b) {
  return a > b ? a : b;
}

// Function to get the number of CPU cores
int get_num_cores() {
    // Default to 4 cores if we can't determine
    int num_cores = 4;
    
    // Try to get the number of processors from sysconf
    long nprocs = sysconf(_SC_NPROCESSORS_ONLN);
    if (nprocs > 0) {
        num_cores = (int)nprocs;
    }
    
    return num_cores;
}

// Create a new list
List* list_init(int size) {
    List* list = malloc(sizeof(List));
    if (list == NULL) {
        perror("malloc list failed");
        exit(1);
    }
    
    list->size = 0;
    list->computed = 0;  // not computed by default
    list->head = NULL;
    list->tail = NULL;
    list->current = NULL;
    
    // Pre-allocate empty partitions for RDDs
    for (int i = 0; i < size; i++) {
        List* partition = malloc(sizeof(List));
        if (partition == NULL) {
            perror("malloc partition failed");
            exit(1);
        }
        partition->size = 0;
        partition->computed = 0;
        partition->head = NULL;
        partition->tail = NULL;
        partition->current = NULL;
        
        list_add_elem(list, partition);
    }
    
    return list;
}

// Add an element to the list
void list_add_elem(List* list, void* data) {
    if (list == NULL) return;
    
    ListNode* node = malloc(sizeof(ListNode));
    if (node == NULL) {
        perror("malloc node failed");
        exit(1);
    }
    
    node->data = data;
    node->next = NULL;
    
    if (list->head == NULL) {
        list->head = node;
    } else {
        list->tail->next = node;
    }
    
    list->tail = node;
    list->size++;
}

// Get element at index
void* list_get(List* list, int idx) {
    if (list == NULL || idx >= list->size || idx < 0) {
        return NULL;
    }
    
    ListNode* current = list->head;
    for (int i = 0; i < idx; i++) {
        if (current == NULL) return NULL;
        current = current->next;
    }
    
    if (current == NULL) return NULL;
    return current->data;
}

// Position iterator at beginning of list
void list_seek_to_start(List* list) {
    if (list == NULL) return;
    list->current = list->head;
}

// Get next element in iteration
void* list_next(List* list) {
    if (list == NULL || list->current == NULL) {
        return NULL;
    }
    
    void* data = list->current->data;
    list->current = list->current->next;
    return data;
}

// Free list and optionally its contents
void list_free(List* list, int free_data) {
    if (list == NULL) return;
    
    ListNode* current = list->head;
    while (current != NULL) {
        ListNode* next = current->next;
        
        if (free_data && current->data != NULL) {
            free(current->data);
            current->data = NULL; // Mark as freed
        }
        
        free(current);
        current = next;
    }
    
    free(list);
}

// Thread pool implementation
typedef struct {
    pthread_t* threads;
    int num_threads;
    
    List* task_queue;
    int tasks_in_progress;
    int stop_flag;
    
    pthread_mutex_t lock;
    pthread_cond_t not_empty;
    pthread_cond_t all_done;
} ThreadPool;

// Global variables
ThreadPool* thread_pool = NULL;
List* metrics_queue = NULL;
pthread_mutex_t metrics_lock = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t metrics_cond = PTHREAD_COND_INITIALIZER;
pthread_t metrics_thread;
FILE* metrics_file = NULL;
int metrics_done = 0;

// Forward declarations
void* worker_thread(void* arg);
void* metrics_monitor(void* arg);
void execute_task(Task* task);
void track_rdd(RDD* rdd);
void free_rdd(RDD* rdd);
void free_all_rdds();

// Add RDD to the tracking list
void track_rdd(RDD* rdd) {
    if (rdd == NULL) return;
    
    RDDNode* node = malloc(sizeof(RDDNode));
    if (node == NULL) {
        perror("malloc RDDNode failed");
        return;
    }
    
    node->rdd = rdd;
    node->next = all_rdds;
    all_rdds = node;
}

// Free an RDD and its resources
void free_rdd(RDD* rdd) {
    if (rdd == NULL) return;
    
    // Free partitions if they exist
    if (rdd->partitions != NULL) {
        for (int i = 0; i < rdd->partitions->size; i++) {
            List* partition = list_get(rdd->partitions, i);
            if (partition != NULL) {
                // For file-backed RDDs with filename storage
                if (rdd->numdependencies == 0 && rdd->trans == MAP) {
                    list_seek_to_start(partition);
                    void* elem;
                    while ((elem = list_next(partition)) != NULL) {
                        if (elem != NULL) {
                            free(elem);  // Free filenames
                        }
                    }
                    // Free the partition without freeing elements again
                    list_free(partition, 0);
                } else {
                    // For other partitions, let the list_free handle the elements
                    list_free(partition, 0);  // Don't free elements to avoid double-free
                }
            }
        }
        
        // Free the list of partitions
        list_free(rdd->partitions, 0);
    }
    
    // Free the RDD struct itself
    free(rdd);
}
// Free all tracked RDDs
void free_all_rdds() {
    RDDNode* current = all_rdds;
    
    while (current != NULL) {
        RDDNode* next = current->next;
        free_rdd(current->rdd);
        free(current);
        current = next;
    }
    
    all_rdds = NULL;
}

// Initialize thread pool
void thread_pool_init(int num_threads) {
    thread_pool = malloc(sizeof(ThreadPool));
    if (thread_pool == NULL) {
        perror("malloc thread_pool failed");
        exit(1);
    }
    
    thread_pool->num_threads = num_threads;
    thread_pool->threads = malloc(num_threads * sizeof(pthread_t));
    if (thread_pool->threads == NULL) {
        perror("malloc threads failed");
        exit(1);
    }
    
    thread_pool->task_queue = list_init(0);
    thread_pool->tasks_in_progress = 0;
    thread_pool->stop_flag = 0;
    
    pthread_mutex_init(&thread_pool->lock, NULL);
    pthread_cond_init(&thread_pool->not_empty, NULL);
    pthread_cond_init(&thread_pool->all_done, NULL);
    
    // Create worker threads
    for (int i = 0; i < num_threads; i++) {
        if (pthread_create(&thread_pool->threads[i], NULL, worker_thread, NULL) != 0) {
            perror("create thread failed");
            exit(1);
        }
    }
}

// Destroy thread pool
void thread_pool_destroy() {
    if (thread_pool == NULL) return;
    
    // Signal all threads to stop
    pthread_mutex_lock(&thread_pool->lock);
    thread_pool->stop_flag = 1;
    pthread_cond_broadcast(&thread_pool->not_empty);
    pthread_mutex_unlock(&thread_pool->lock);
    
    // Wait for all threads to finish
    for (int i = 0; i < thread_pool->num_threads; i++) {
        pthread_join(thread_pool->threads[i], NULL);
    }
    
    // Clean up resources
    pthread_mutex_destroy(&thread_pool->lock);
    pthread_cond_destroy(&thread_pool->not_empty);
    pthread_cond_destroy(&thread_pool->all_done);
    
    if (thread_pool->task_queue != NULL) {
        list_free(thread_pool->task_queue, 1);
    }
    
    if (thread_pool->threads != NULL) {
        free(thread_pool->threads);
    }
    
    free(thread_pool);
    thread_pool = NULL;
}

// Wait for all tasks to complete
void thread_pool_wait() {
    if (thread_pool == NULL) return;
    
    pthread_mutex_lock(&thread_pool->lock);
    
    while (thread_pool->task_queue->size > 0 || thread_pool->tasks_in_progress > 0) {
        pthread_cond_wait(&thread_pool->all_done, &thread_pool->lock);
    }
    
    pthread_mutex_unlock(&thread_pool->lock);
}

// Add task to thread pool
void thread_pool_submit(Task* task) {
    if (thread_pool == NULL || task == NULL) return;
    
    pthread_mutex_lock(&thread_pool->lock);
    
    // Create task metric
    TaskMetric* metric = malloc(sizeof(TaskMetric));
    if (metric == NULL) {
        perror("malloc metric failed");
        exit(1);
    }
    
    metric->rdd = task->rdd;
    metric->pnum = task->pnum;
    clock_gettime(CLOCK_MONOTONIC, &metric->created);
    task->metric = metric;
    
    // Add task to queue
    list_add_elem(thread_pool->task_queue, task);
    
    // Signal that a task is available
    pthread_cond_signal(&thread_pool->not_empty);
    pthread_mutex_unlock(&thread_pool->lock);
}

// Worker thread function
void* worker_thread(void* arg) {
    (void)arg;
    
    while (1) {
        Task* task = NULL;
        
        pthread_mutex_lock(&thread_pool->lock);
        
        // Wait until there's work or we're told to stop
        while (thread_pool->task_queue->size == 0 && !thread_pool->stop_flag) {
            pthread_cond_wait(&thread_pool->not_empty, &thread_pool->lock);
        }
        
        // Check if we should exit
        if (thread_pool->stop_flag && thread_pool->task_queue->size == 0) {
            pthread_mutex_unlock(&thread_pool->lock);
            break;
        }
        
        // Get a task from the queue with minimal time in critical section
        if (thread_pool->task_queue->size > 0) {
            list_seek_to_start(thread_pool->task_queue);
            task = list_next(thread_pool->task_queue);
            
            // Remove task from queue
            if (thread_pool->task_queue->head != NULL) {
                ListNode* next = thread_pool->task_queue->head->next;
                free(thread_pool->task_queue->head);
                thread_pool->task_queue->head = next;
                if (next == NULL) {
                    thread_pool->task_queue->tail = NULL;
                }
                thread_pool->task_queue->size--;
            }
            
            thread_pool->tasks_in_progress++;
        }
        
        pthread_mutex_unlock(&thread_pool->lock);
        
        // Execute the task if we got one (outside of critical section)
        if (task != NULL) {
            // Update metric
            clock_gettime(CLOCK_MONOTONIC, &task->metric->scheduled);
            
            // Execute the task
            execute_task(task);
            
            // Calculate duration
            struct timespec end_time;
            clock_gettime(CLOCK_MONOTONIC, &end_time);
            task->metric->duration = TIME_DIFF_MICROS(task->metric->scheduled, end_time);
            
            // Add metric to queue with minimal lock time
            TaskMetric* metric = task->metric;
            pthread_mutex_lock(&metrics_lock);
            list_add_elem(metrics_queue, metric);
            pthread_cond_signal(&metrics_cond);
            pthread_mutex_unlock(&metrics_lock);
            
            // Free task
            free(task);
            
            // Mark task as completed
            pthread_mutex_lock(&thread_pool->lock);
            thread_pool->tasks_in_progress--;
            
            // Signal if all tasks are done
            if (thread_pool->task_queue->size == 0 && thread_pool->tasks_in_progress == 0) {
                pthread_cond_signal(&thread_pool->all_done);
            }
            pthread_mutex_unlock(&thread_pool->lock);
        }
    }
    
    return NULL;
}
// Metrics monitoring thread
void* metrics_monitor(void* arg) {
    (void)arg; // Suppress unused parameter warning
    
    metrics_file = fopen("metrics.log", "w");
    if (metrics_file == NULL) {
        perror("open metrics.log failed");
        exit(1);
    }
    
    while (1) {
        pthread_mutex_lock(&metrics_lock);
        
        // Wait for metrics or shutdown signal
        while (metrics_queue->size == 0 && !metrics_done) {
            pthread_cond_wait(&metrics_cond, &metrics_lock);
        }
        
        // Check if we should exit
        if (metrics_queue->size == 0 && metrics_done) {
            pthread_mutex_unlock(&metrics_lock);
            break;
        }
        
        // Process all available metrics
        while (metrics_queue->size > 0) {
            list_seek_to_start(metrics_queue);
            TaskMetric* metric = list_next(metrics_queue);
            
            // Remove from queue
            if (metrics_queue->head != NULL) {
                ListNode* next = metrics_queue->head->next;
                free(metrics_queue->head);
                metrics_queue->head = next;
                if (next == NULL) {
                    metrics_queue->tail = NULL;
                }
                metrics_queue->size--;
            }
            
            // Print metric
            print_formatted_metric(metric, metrics_file);
            fflush(metrics_file);
            
            // Free metric
            free(metric);
        }
        
        pthread_mutex_unlock(&metrics_lock);
    }
    
    fclose(metrics_file);
    return NULL;
}

// Execute a task (materialize a partition)
void execute_task(Task* task) {
    if (task == NULL || task->rdd == NULL) return;
    
    RDD* rdd = task->rdd;
    int part_num = task->pnum;
    
    if (rdd->partitions == NULL || part_num >= rdd->partitions->size) return;
    
    List* output_partition = list_get(rdd->partitions, part_num);
    if (output_partition == NULL) return;
    
    // Apply the appropriate transformation based on the type:
    switch (rdd->trans) {
        case MAP: {
            if (rdd->numdependencies <= 0 || rdd->dependencies[0] == NULL) return;
            
            RDD* dep = rdd->dependencies[0];
            if (dep->partitions == NULL || part_num >= dep->partitions->size) return;
            
            List* input_partition = list_get(dep->partitions, part_num);
            if (input_partition == NULL) return;
            
            Mapper map_fn = (Mapper)rdd->fn;
            if (map_fn == NULL) return;
            
            // Special handling for file-backed RDDs (RDDFromFiles)
            if (dep->numdependencies == 0) {
                list_seek_to_start(input_partition);
                char* filename = (char*)list_next(input_partition);
                if (filename == NULL) return;
                
                FILE* fp = fopen(filename, "r");
                if (fp == NULL) {
                    perror("fopen");
                    return;
                }
                
                // Use GetLines to read lines from the file
                void* line;
                while ((line = map_fn(fp)) != NULL) {
                    list_add_elem(output_partition, line);
                }
                
                fclose(fp);
            } else {
                // Regular map operation for non-file RDDs
                list_seek_to_start(input_partition);
                void* elem;
                while ((elem = list_next(input_partition)) != NULL) {
                    void* result = map_fn(elem);
                    if (result != NULL) {
                        list_add_elem(output_partition, result);
                    }
                }
            }
            break;
        }
        case FILTER: {
            if (rdd->numdependencies <= 0 || rdd->dependencies[0] == NULL) return;
            
            RDD* dep = rdd->dependencies[0];
            if (dep->partitions == NULL || part_num >= dep->partitions->size) return;
            
            List* input_partition = list_get(dep->partitions, part_num);
            if (input_partition == NULL) return;
            
            Filter filter_fn = (Filter)rdd->fn;
            if (filter_fn == NULL) return;
            
            list_seek_to_start(input_partition);
            void* elem;
            while ((elem = list_next(input_partition)) != NULL) {
                if (filter_fn(elem, rdd->ctx)) {
                    list_add_elem(output_partition, elem);
                }
            }
            break;
        }
        case PARTITIONBY: {
            if (rdd->numdependencies <= 0 || rdd->dependencies[0] == NULL) return;
            
            RDD* dep = rdd->dependencies[0];
            if (dep->partitions == NULL) return;
            
            Partitioner part_fn = (Partitioner)rdd->fn;
            if (part_fn == NULL) return;
            
            int num_parts = rdd->partitions->size;
            
            for (int i = 0; i < dep->partitions->size; i++) {
                List* input_partition = list_get(dep->partitions, i);
                if (input_partition == NULL) continue;
                
                ListNode* node = input_partition->head;
                while (node != NULL) {
                    void* elem = node->data;
                    unsigned long target_part = part_fn(elem, num_parts, rdd->ctx);
                    if ((int)target_part == part_num) {
                        list_add_elem(output_partition, elem);
                    }
                    node = node->next;
                }
            }
            break;
        }
        case JOIN: {
            if (rdd->numdependencies < 2 || rdd->dependencies[0] == NULL || rdd->dependencies[1] == NULL) return;
            
            RDD* dep1 = rdd->dependencies[0];
            RDD* dep2 = rdd->dependencies[1];
            
            if (dep1->partitions == NULL || dep2->partitions == NULL ||
                part_num >= dep1->partitions->size || part_num >= dep2->partitions->size)
                return;
            
            List* input_partition1 = list_get(dep1->partitions, part_num);
            List* input_partition2 = list_get(dep2->partitions, part_num);
            
            if (input_partition1 == NULL || input_partition2 == NULL) return;
            
            Joiner join_fn = (Joiner)rdd->fn;
            if (join_fn == NULL) return;
            
            list_seek_to_start(input_partition1);
            void* elem1;
            while ((elem1 = list_next(input_partition1)) != NULL) {
                list_seek_to_start(input_partition2);
                void* elem2;
                while ((elem2 = list_next(input_partition2)) != NULL) {
                    void* result = join_fn(elem1, elem2, rdd->ctx);
                    if (result != NULL) {
                        list_add_elem(output_partition, result);
                    }
                }
            }
            break;
        }
    } // end switch

    // Mark the output partition as computed even if no elements were added.
    output_partition->computed = 1;
}
// Create and initialize RDD
RDD *create_rdd(int numdeps, Transform t, void *fn, ...)
{
  RDD *rdd = malloc(sizeof(RDD));
  if (rdd == NULL)
  {
    printf("error mallocing new rdd\n");
    exit(1);
  }

  va_list args;
  va_start(args, fn);

  int maxpartitions = 0;
  for (int i = 0; i < numdeps; i++)
  {
    RDD *dep = va_arg(args, RDD*);
    rdd->dependencies[i] = dep;
    maxpartitions = max(maxpartitions, dep->partitions ? dep->partitions->size : 0);
  }
  va_end(args);

  rdd->numdependencies = numdeps;
  rdd->trans = t;
  rdd->fn = fn;
  rdd->partitions = NULL;
  rdd->ctx = NULL;
  
  // For non-partitionBy transformations, initialize partitions
  if (t != PARTITIONBY && maxpartitions > 0) {
    rdd->partitions = list_init(maxpartitions);
  }
  
  // Track this RDD for cleanup
  track_rdd(rdd);
  
  return rdd;
}

/* RDD constructors */
RDD *map(RDD *dep, Mapper fn)
{
  return create_rdd(1, MAP, fn, dep);
}

RDD *filter(RDD *dep, Filter fn, void *ctx)
{
  RDD *rdd = create_rdd(1, FILTER, fn, dep);
  rdd->ctx = ctx;
  return rdd;
}

RDD *partitionBy(RDD *dep, Partitioner fn, int numpartitions, void *ctx)
{
  RDD *rdd = create_rdd(1, PARTITIONBY, fn, dep);
  rdd->partitions = list_init(numpartitions);
  rdd->ctx = ctx;
  // Make sure we store the number of partitions explicitly
  return rdd;
}

RDD *join(RDD *dep1, RDD *dep2, Joiner fn, void *ctx)
{
  RDD *rdd = create_rdd(2, JOIN, fn, dep1, dep2);
  rdd->ctx = ctx;
  return rdd;
}

/* A special mapper */
void *identity(void *arg)
{
  return arg;
}

/* Special RDD constructor.
 * By convention, this is how we read from input files. */
RDD *RDDFromFiles(char **filenames, int numfiles) {
  RDD *rdd = malloc(sizeof(RDD));
  if (rdd == NULL) {
    perror("malloc rdd failed");
    exit(1);
  }
  
  rdd->partitions = list_init(numfiles);

  for (int i = 0; i < numfiles; i++) {
    // Store the filename instead of the open file pointer
    char* filename = strdup(filenames[i]);
    if (filename == NULL) {
      perror("strdup filename failed");
      exit(1);
    }
    
    List* partition = list_get(rdd->partitions, i);
    if (partition != NULL) {
      list_add_elem(partition, filename);
    } else {
      printf("Error: Partition %d is NULL\n", i);
    }
  }

  rdd->numdependencies = 0;
  rdd->trans = MAP;
  rdd->fn = (void *)identity;
  rdd->ctx = NULL;
  
  // Track this RDD for cleanup
  track_rdd(rdd);
  
  return rdd;
}

// Check if an RDD partition is already materialized
int is_materialized(RDD* rdd, int part_num) {
    if (rdd == NULL || rdd->partitions == NULL || part_num >= rdd->partitions->size) {
        return 0;
    }
    
    List* partition = list_get(rdd->partitions, part_num);
    // Return true if the partition has been marked computed, regardless of its size.
    return (partition != NULL && partition->computed);
}

// Recursive function to execute an RDD and its dependencies
void execute(RDD* rdd) {
    if (rdd == NULL) return;
    
    // Optimization: Check if already materialized first to avoid unnecessary recursion
    if (rdd->partitions != NULL) {
        int all_materialized = 1;
        for (int i = 0; i < rdd->partitions->size; i++) {
            if (!is_materialized(rdd, i)) {
                all_materialized = 0;
                break;
            }
        }
        
        if (all_materialized) {
            return;  // Already materialized
        }
    }
    
    // First, execute all dependencies
    for (int i = 0; i < rdd->numdependencies; i++) {
        execute(rdd->dependencies[i]);
    }
    
    // Skip if RDD is a file-backed RDD (RDDFromFiles)
    if (rdd->numdependencies == 0) {
        return;
    }
    
    // Create and submit tasks for each partition
    for (int i = 0; i < rdd->partitions->size; i++) {
        if (!is_materialized(rdd, i)) {
            Task* task = malloc(sizeof(Task));
            if (task == NULL) {
                perror("malloc task failed");
                exit(1);
            }
            
            task->rdd = rdd;
            task->pnum = i;
            task->metric = NULL;  // Will be set by thread_pool_submit
            
            thread_pool_submit(task);
        }
    }
    
    // Wait for all partitions to be materialized
    thread_pool_wait();
}
// Initialize the MiniSpark framework
void MS_Run() {
    // Get number of available cores
    int num_cores = get_num_cores();
    
    // Initialize thread pool
    thread_pool_init(num_cores);
    
    // Initialize metrics queue and start metrics thread
    metrics_queue = list_init(0);
    metrics_done = 0;
    
    // Initialize RDD tracking
    all_rdds = NULL;
    
    if (pthread_create(&metrics_thread, NULL, metrics_monitor, NULL) != 0) {
        perror("create metrics thread failed");
        exit(1);
    }
}

// Tear down the MiniSpark framework
void MS_TearDown() {
    // Wait for all tasks to complete
    thread_pool_wait();
    
    // Stop thread pool
    thread_pool_destroy();
    
    // Signal metrics thread to stop and wait for it
    pthread_mutex_lock(&metrics_lock);
    metrics_done = 1;
    pthread_cond_signal(&metrics_cond);
    pthread_mutex_unlock(&metrics_lock);
    
    pthread_join(metrics_thread, NULL);
    
    // Free metrics queue
    if (metrics_queue != NULL) {
        list_free(metrics_queue, 0);
    }
    
    // Skip RDD cleanup since the program is exiting
    // Operating system will reclaim all memory
}
// Count all elements in an RDD
int count(RDD *rdd) {
    if (rdd == NULL) return 0;
    
    execute(rdd);
    
    int count = 0;
    if (rdd->partitions != NULL) {
        for (int i = 0; i < rdd->partitions->size; i++) {
            List* partition = list_get(rdd->partitions, i);
            if (partition != NULL) {
                count += partition->size;
            }
        }
    }
    
    return count;
}

// Print all elements in an RDD
void print(RDD *rdd, Printer p) {
    if (rdd == NULL || p == NULL) return;
    
    // Make sure the RDD is materialized
    execute(rdd);
    
    // Print each element from each partition
    if (rdd->partitions != NULL) {
        for (int i = 0; i < rdd->partitions->size; i++) {
            List* partition = list_get(rdd->partitions, i);
            if (partition != NULL) {
                list_seek_to_start(partition);
                
                void* elem;
                while ((elem = list_next(partition)) != NULL) {
                    p(elem);
                }
            }
        }
    }
}