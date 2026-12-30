# Notes

**Team:** Bedarbakht Sharifi

**How to run my image:**

The project uses Docker to run three server nodes: node-a, node-b, and node-c. Each node runs the same Python program with different environment variables (`NODE_ID` and `PEERS`). The image is published to GitHub Container Registry.

**One design decision and why:**

I used HTTP with JSON messages for communication between nodes. I also used background threads for sending messages so that a node can respond to a client quickly, even when another node is unavailable. For message ordering, I implemented Lamport clocks, vector clocks, and causal ordering. The replicated key-value store uses version vectors to detect concurrent updates.

**One bug I had, how I found it, and a link to the commit that fixed it:**

During Part 2, the vector clock test failed because the server disconnected when handling a message. I checked the error and found that the `sequence` variable was updated inside `do_POST` without being declared global. I fixed this by adding `sequence` to the global declaration. After the fix, the vector clock test passed.

Commit: https://github.com/bedarbakhtsharifi06-prog/cdc-lab2/commit/aa0a239
