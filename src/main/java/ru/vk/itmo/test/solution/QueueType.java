package ru.vk.itmo.test.solution;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

enum QueueType {
    ARRAY,
    LINKED,
    TRANSFER,
    ;

    BlockingQueue<Runnable> create(int capacity) {
        return switch (this) {
            case ARRAY -> new ArrayBlockingQueue<>(capacity);
            case LINKED -> new LinkedBlockingQueue<>(capacity);
            case TRANSFER -> new BoundedTransferQueue(capacity);
        };
    }
}
