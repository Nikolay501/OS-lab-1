#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <unistd.h>

#define TOTAL_EVENTS 10

typedef struct {
    int event_id;
    const char* description;
} EventData;

typedef struct {
    pthread_mutex_t mutex;
    pthread_cond_t cond;
    int is_ready;
    EventData* shared_pointer;
} Monitor;

Monitor monitor;

void* producer_thread(void* arg) {
    for (int i = 1; i <= TOTAL_EVENTS; i++) {
        sleep(1);

        pthread_mutex_lock(&monitor.mutex);

        while (monitor.is_ready == 1) {
            pthread_cond_wait(&monitor.cond, &monitor.mutex);
        }

        EventData* new_event = (EventData*)malloc(sizeof(EventData));
        new_event->event_id = i;
        new_event->description = "Важные данные";

        monitor.shared_pointer = new_event;
        monitor.is_ready = 1;

        printf("[Поставщик] Отправлено событие №%d (адрес в памяти: %p)\n", 
               new_event->event_id, (void*)new_event);

        pthread_cond_signal(&monitor.cond);

        pthread_mutex_unlock(&monitor.mutex);
    }
    return NULL;
}

void* consumer_thread(void* arg) {
    for (int i = 1; i <= TOTAL_EVENTS; i++) {
        pthread_mutex_lock(&monitor.mutex);

        while (monitor.is_ready == 0) {
            pthread_cond_wait(&monitor.cond, &monitor.mutex);
        }

        EventData* received_data = monitor.shared_pointer;

        printf("[Потребитель] Обработано событие №%d: '%s' (адрес: %p)\n\n", 
               received_data->event_id, received_data->description, (void*)received_data);

        free(received_data);
        monitor.shared_pointer = NULL;
        monitor.is_ready = 0;

        pthread_cond_signal(&monitor.cond);

        pthread_mutex_unlock(&monitor.mutex);
    }
    return NULL;
}

int main() {
    pthread_t prod_tid, cons_tid;

    pthread_mutex_init(&monitor.mutex, NULL);
    pthread_cond_init(&monitor.cond, NULL);
    monitor.is_ready = 0;
    monitor.shared_pointer = NULL;

    printf("--- Старт работы монитора ---\n\n");

    pthread_create(&prod_tid, NULL, producer_thread, NULL);
    pthread_create(&cons_tid, NULL, consumer_thread, NULL);

    pthread_join(prod_tid, NULL);
    pthread_join(cons_tid, NULL);

    pthread_mutex_destroy(&monitor.mutex);
    pthread_cond_destroy(&monitor.cond);

    printf("--- Все события успешно обработаны ---\n");
    return 0;
}