#define _POSIX_C_SOURCE 200112L
#include<stdio.h>
#include<stdlib.h>
#include<pthread.h>
#include<semaphore.h>
#include<unistd.h>
#include<stdint.h>
#include<sys/time.h>
#include<time.h>
#include<errno.h>
#include<string.h>
#include<assert.h>

typedef struct Arrival {
    int student_id;
    int prev_visits;
    struct Arrival *next;
} Arrival;

typedef struct QueueNode {
    int student_id;
    struct QueueNode *next;
} QueueNode;

typedef struct FIFOQueue {
     QueueNode* head;
     QueueNode* tail;
     int size;
} FIFOQueue;


int NUM_STUDENTS = 0;
int NUM_TUTORS = 0;
int NUM_CHAIRS = 0;
int HELP_REQ = 0;


pthread_t* student_threads;
pthread_t* tutor_threads;
pthread_t coordinator_thread;


sem_t arrival_sem;
sem_t tutor_sem;

pthread_mutex_t global_mutex = PTHREAD_MUTEX_INITIALIZER;

Arrival *arrival_head = NULL;
Arrival *arrival_tail = NULL;
int arrival_count = 0;

// Priority queue for waiting students: index 0 is priority 1, index 1 is priority 2
FIFOQueue *priority_queues = NULL;
int max_priority_levels = 0;

FIFOQueue tutor_queue = {NULL, NULL, 0};

int empty_chairs = 0;
int completed_students = 0;
int waiting_students = 0;

// array of semaphores, one per student
sem_t *student_sem; 
int *student_visits;
int *student_assigned_tutor;

int current_sessions = 0;
int total_sessions_all = 0;

int shutdown_flag = 0;


static inline void sleep_us(long usec) {
    struct timespec req;
    req.tv_sec = usec / 1000000L;
    req.tv_nsec = (usec % 1000000L) * 1000L;
    nanosleep(&req, NULL);
}

void fifo_init(FIFOQueue *q){
   q->head = q->tail = NULL;
   q->size = 0;
}

void fifo_push(FIFOQueue *q, int student_id){
    QueueNode *n = malloc(sizeof(QueueNode));
    if(!n){
    	perror("malloc");
	exit(1);
    }
    n->student_id = student_id;
    n->next = NULL;
    if(q->tail){
    	q->tail->next = n;
    } else {
    	q->head = n;
    }

    q->tail = n;
    q->size++;

}

int fifo_pop(FIFOQueue *q){
    if(!q->head)
    return -1;

    QueueNode *n = q->head;
    int id = n->student_id;
    q->head = n->next;

    if(!q->head)
    q->tail = NULL;
    free(n);

    q->size--;
    return id;
}

void arrival_push(int sid, int prev_visits) {
   Arrival *a = malloc(sizeof(Arrival));
   if(!a){
      perror("malloc");
      exit(1);
   }
   a->student_id = sid;
   a->prev_visits = prev_visits;
   a->next = NULL;
   if(!arrival_tail){
      arrival_head = arrival_tail = a;
   } else {
      arrival_tail->next = a;
      arrival_tail = a;
   }
   arrival_count++;
}

Arrival *arrival_pop(){
   if(!arrival_head)
   return NULL;
   Arrival *a = arrival_head;
   arrival_head = a->next;
   if(!arrival_head)
   arrival_tail = NULL;
   arrival_count--;
   return a;
}

static inline unsigned int fast_rand_seed() {
    struct timeval tv;
    gettimeofday(&tv, NULL);
    return (unsigned int)(tv.tv_usec ^ tv.tv_sec ^ getpid());
}

void *coordinator_func(void* arg){
    (void)arg;
    while(1){
       sem_wait(&arrival_sem);
       pthread_mutex_lock(&global_mutex);
       if(shutdown_flag && arrival_count == 0 && waiting_students == 0){
       	   pthread_mutex_unlock(&global_mutex);
	   break;
       }

       while(arrival_count>0){
           Arrival *a = arrival_pop();
	   if(!a) break;

	   int sid = a->student_id;
	   int prev = a->prev_visits;

	   if(prev<0)
	   prev = 0;
	   if(prev>=max_priority_levels) 
	   prev = max_priority_levels-1;
	   fifo_push(&priority_queues[prev], sid);
	   waiting_students++;

	   int total_requests = total_sessions_all + waiting_students;

	   printf("C: Student %d with priority %d in queue. Waiting students = %d. Total help requested so far = %d.\n", sid, prev + 1, waiting_students, total_requests);
           fflush(stdout);
           free(a);
         }

	 while(waiting_students>0){
	    int chosen_sid = -1;
	    for(int lvl =0;lvl<max_priority_levels;lvl++){
	        if(priority_queues[lvl].size >0){
		   chosen_sid = fifo_pop(&priority_queues[lvl]);
		   break;
		}
	    }

	    if(chosen_sid == -1)
	    break;

	    fifo_push(&tutor_queue, chosen_sid);
	    waiting_students--;

	    sem_post(&tutor_sem);
	   }

	   pthread_mutex_unlock(&global_mutex);
       }
       return NULL;
}


void *tutor_func(void *arg){
   int tid = (int)(intptr_t)arg;
   while(1){
      sem_wait(&tutor_sem);
      pthread_mutex_lock(&global_mutex);

      if(shutdown_flag && tutor_queue.size == 0){
           pthread_mutex_unlock(&global_mutex);
	   break;
      }


      int sid = fifo_pop(&tutor_queue);
      if(sid<0){
          pthread_mutex_unlock(&global_mutex);
	  continue;
      }


      current_sessions++;
      total_sessions_all++;
      int sessions_being = current_sessions;
      int total_sessions = total_sessions_all;

      printf("T: Student %d tutored by Tutor %d. Total sessions being tutored = %d. Total sessions tutored by all = %d.\n", sid, tid, sessions_being, total_sessions);
      fflush(stdout);
      if (empty_chairs < NUM_CHAIRS) {
          empty_chairs++;
      }

      student_assigned_tutor[sid] = tid;

      sem_post(&student_sem[sid]);

      pthread_mutex_unlock(&global_mutex);

      sleep_us(200);

      pthread_mutex_lock(&global_mutex);
      current_sessions--;
      //student_visits[sid]++;

      //if (student_visits[sid] >= HELP_REQ) {
      //    completed_students++;
     // }
      
      //if (completed_students >= NUM_STUDENTS) {
      //     shutdown_flag = 1;
//	   for (int i = 0; i < NUM_TUTORS; ++i) sem_post(&tutor_sem);
  //     }

      pthread_mutex_unlock(&global_mutex);

   }
   return NULL;
}


void *student_func(void *arg) {
    int sid = (int)(intptr_t)arg;
    unsigned int rnd = fast_rand_seed() ^ sid;
    while (1) {

    rnd = rnd * 1103515245u + 12345u;
    int ms = (int)((rnd >> 16) % 3); /* yields 0,1,2 */
    sleep_us(ms * 1000L);

    pthread_mutex_lock(&global_mutex);

    if (empty_chairs > 0) {
        empty_chairs--;
	int chairs_now = empty_chairs;

	arrival_push(sid, student_visits[sid]);
	pthread_mutex_unlock(&global_mutex);

	printf("S: Student %d takes a seat. Empty chairs remaining = %d.\n", sid, chairs_now);
	fflush(stdout);

	sem_post(&arrival_sem);
	sem_wait(&student_sem[sid]);

	pthread_mutex_lock(&global_mutex);
	int tid = student_assigned_tutor[sid];
	pthread_mutex_unlock(&global_mutex);

	printf("S: Student %d receives help from Tutor %d.\n", sid, tid);
	fflush(stdout);
        
	sleep_us(200);
        
	pthread_mutex_lock(&global_mutex);
	student_visits[sid]++;
	if (student_visits[sid] >= HELP_REQ) {
	     completed_students++;
	     if(completed_students>=NUM_STUDENTS){
	         shutdown_flag = 1;
		 sem_post(&arrival_sem);
		 for(int i=0;i<NUM_TUTORS;i++)
		 sem_post(&tutor_sem);
	     }
	     pthread_mutex_unlock(&global_mutex);
             break;
        }
        pthread_mutex_unlock(&global_mutex);
      } else {
        pthread_mutex_unlock(&global_mutex);
	printf("S: Student %d found no empty chair. Will come again later.\n", sid);
	fflush(stdout);
      }
    }
    return NULL;
}



int main(int argc, char **argv) {
    if (argc != 5) {
        fprintf(stderr, "Usage: %s <#students> <#tutors> <#chairs> <#help>\n", argv[0]);
        return 1;
     }

    NUM_STUDENTS = atoi(argv[1]);
    NUM_TUTORS = atoi(argv[2]);
    NUM_CHAIRS = atoi(argv[3]);
    HELP_REQ = atoi(argv[4]);

    if (NUM_STUDENTS <= 0 || NUM_TUTORS <= 0 || NUM_CHAIRS < 0 || HELP_REQ <= 0) {
        fprintf(stderr, "Invalid arguments. All values must be positive integers (chairs may be zero or more).\n");
        return 1;
    }


    student_threads = malloc(sizeof(pthread_t) * NUM_STUDENTS);
    tutor_threads = malloc(sizeof(pthread_t) * NUM_TUTORS);
    student_sem = malloc(sizeof(sem_t) * NUM_STUDENTS);
    student_visits = malloc(sizeof(int) * NUM_STUDENTS);
    student_assigned_tutor = malloc(sizeof(int) * NUM_STUDENTS);
    if (!student_threads || !tutor_threads || !student_sem || !student_visits || !student_assigned_tutor) {
         perror("malloc");
	 return 1;
     }

     for (int i = 0; i < NUM_STUDENTS; ++i) {
          sem_init(&student_sem[i], 0, 0);
          student_visits[i] = 0;
          student_assigned_tutor[i] = -1;
     }

     max_priority_levels = HELP_REQ;
     priority_queues = malloc(sizeof(FIFOQueue) * max_priority_levels);
     if (!priority_queues) { perror("malloc"); return 1; }
     for (int i = 0; i < max_priority_levels; ++i) fifo_init(&priority_queues[i]);
     fifo_init(&tutor_queue);

     sem_init(&arrival_sem, 0, 0);
     sem_init(&tutor_sem, 0, 0);

     empty_chairs = NUM_CHAIRS;
     waiting_students = 0;
     completed_students = 0;
     current_sessions = 0;
     total_sessions_all = 0;
     shutdown_flag = 0;

     srand((unsigned)time(NULL) ^ getpid());

     if (pthread_create(&coordinator_thread, NULL, coordinator_func, NULL) != 0) {
         perror("pthread_create coordinator");
         return 1;
     }

     for (int t = 0; t < NUM_TUTORS; ++t) {
          if (pthread_create(&tutor_threads[t], NULL, tutor_func, (void*)(intptr_t)t) != 0) {
              perror("pthread_create tutor");
              return 1;
         }
     }

     for (int s = 0; s < NUM_STUDENTS; ++s) {
         if (pthread_create(&student_threads[s], NULL, student_func, (void*)(intptr_t)s) != 0) {
             perror("pthread_create student");
             return 1;
         }
      }


      for (int s = 0; s < NUM_STUDENTS; ++s) {
           pthread_join(student_threads[s], NULL);
      }

      pthread_mutex_lock(&global_mutex);
      shutdown_flag = 1;
      pthread_mutex_unlock(&global_mutex);
          
      sem_post(&arrival_sem);
      for (int i = 0; i < NUM_TUTORS; ++i) sem_post(&tutor_sem);


      pthread_join(coordinator_thread, NULL);
      for (int t = 0; t < NUM_TUTORS; ++t) {
           pthread_join(tutor_threads[t], NULL);
      }
      sem_destroy(&arrival_sem);
      sem_destroy(&tutor_sem);
      for (int i = 0; i < NUM_STUDENTS; ++i) sem_destroy(&student_sem[i]);
      free(student_threads);
      free(tutor_threads);
      free(student_sem);
      free(student_visits);
      free(student_assigned_tutor);
      for (int i = 0; i < max_priority_levels; ++i) {
	   while (priority_queues[i].size > 0) fifo_pop(&priority_queues[i]);
      }
      free(priority_queues);
      while (tutor_queue.size > 0) fifo_pop(&tutor_queue);
		     
      while (arrival_head) {
         Arrival *a = arrival_pop();
         if (a) free(a);
       }

       return 0;
}

