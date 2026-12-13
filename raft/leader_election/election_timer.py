import random
import threading


class ElectionTimer:
    def __init__(self, on_timeout, min_timeout=0.15, max_timeout=0.30):
        """
        params:
        on_timeout: this is the function to execute when timeout expires
        min and max timeout are the range of timeout values in seconds.
        The actual timeout will be choosen between these numbers.

        eg:
        timer = ElectionTimer(
            on_timeout=election.start_election, # pass function reference and when timeout expires
                                                # this function will be executed
            min_timeout=0.15,
            max_timeout=0.30
        )
        """
        # Validate timeout configuration.
        if min_timeout <= 0 or max_timeout < min_timeout:
            raise ValueError("Invalid election timeout configuration")

        # Callback executed when the election timeout expires.
        self.on_timeout = on_timeout

        # Minimum and maximum randomized timeout values.
        self.min_timeout = min_timeout
        self.max_timeout = max_timeout

        # Synchronizes timer operations and protects timer state.
        # a node will be listening to heatbeat in one thread, performing task in another
        # and in this thread counting time so, need some coordination between them
        self._condition = threading.Condition()

        # Indicates whether the timer should terminate.
        self._stopped = False

        # Indicates whether the timer has been started.
        self._started = False

        # Incremented whenever the timer is reset.
        # This helps the tread to know we have moved on from prevous counting and starting fresh.
        self._generation = 0

        # Background thread responsible for monitoring the timeout.
        self._thread = None

    def _get_random_timeout(self):
        """Return a randomized election timeout in seconds."""
        return random.uniform(self.min_timeout, self.max_timeout)

    def start(self):
        """Start the election timer background thread."""

        # first get the lock, only one thread can hold the condition lock
        # this is need to prevent multiple threads modifying the same shared variables
        # at once
        with self._condition:
            # if the timer is already started in a thread
            # no need to create a new timer thread so we return
            if self._started:
                return

            self._started = True
            self._generation += 1

            # creat the tread
            self._thread = threading.Thread(
                target=self._run, # fun to run 
                daemon=True # if main terminates, thread is abruptly stopped
            )

            self._thread.start() # start the thread

    def reset(self):
        """Restart the election timeout."""
        with self._condition: # get the lock first
            if self._stopped or not self._started: 
                # this means some thread was counting and it was stopped
                # a timer that was stopped doesn't just reset so do nothing, let it be
                # also if the counting thread was never created in the first place then do nothing as well.
                return

            self._generation += 1
            self._condition.notify_all() 
            # wake up the waiting thread, it will check the shared variable
            # see that the generation has moved on so it will begin new timer

    def stop(self):
        """Stop the timer and terminate its background thread."""
        with self._condition:
            # if the timer was stopped already or it was not started at all, no bother
            if not self._started or self._stopped: 
                return

            self._stopped = True
            self._condition.notify_all()
            # notify waiting thread, it will check the shared vars 
            # and know that timer has been stopped

        # Wait for the background thread to terminate.
        if threading.current_thread() != self._thread:
            self._thread.join()

    def _run(self):
        """Background loop that monitors election timeout expiration."""
        while True:
            with self._condition: # acquire the lock
                # if the timer was asked to stop, then exit the thread
                if self._stopped:
                    return

                # Capture the current reset generation.
                # as this thread never actually actually dies, in each iteration
                # we check if generation has changed or not
                generation = self._generation

                # Select a new randomized timeout.
                timeout = self._get_random_timeout()

                # BLOCKING PROCESS for this thread. It releases the lock for others
                # when the hearbeat handling thread or some other thread, 
                # triggers stop or reset function, the bolck is realeased 
                # or when the timeout is reached
                self._condition.wait_for(
                    lambda: self._stopped or self._generation != generation,
                    timeout=timeout
                )

                # the the wait is over because stop is triggered, exit don't reset
                if self._stopped:
                    return

                # A reset occurred, so restart the countdown i.e continue the loop
                if self._generation != generation:
                    continue
                
            # Timeout expired. Execute the election callback.
            self.on_timeout()
