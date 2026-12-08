compile_error!(
    "waiter: Linux is not yet supported (rollout step 7: pidfd, signalfd on epoll). \
     It will not fall back to sleeping."
);
