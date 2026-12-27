compile_error!(
    "waiter: Linux is not yet supported (rollout step 7: pidfd, signalfd on epoll). \
     It will not fall back to sleeping. Set default-features = false to build without the \
     `process` feature: condition, duration, port, file, ready and stream waits work on Linux."
);
