package ru.vk.itmo.test.solution.breaker;

public interface CircuitBreaker {

    CircuitBreaker DISABLED = new CircuitBreaker() {
        @Override
        public boolean tryAcquire() {
            return true;
        }

        @Override
        public void onSuccess() {
        }

        @Override
        public void onFailure() {
        }

        @Override
        public void release() {
        }
    };

    boolean tryAcquire();

    void onSuccess();

    void onFailure();

    void release();
}
