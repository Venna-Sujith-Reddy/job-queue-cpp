CXX      ?= c++
CXXFLAGS ?= -std=c++17 -O2 -Wall -Wextra -Wpedantic -pthread -Iinclude
BUILD    := build

LIB_SRCS := src/wal.cpp src/queue.cpp src/worker_pool.cpp
LIB_OBJS := $(LIB_SRCS:src/%.cpp=$(BUILD)/%.o)

.PHONY: all test crash tsan asan bench demo clean

all: $(BUILD)/test_queue $(BUILD)/bench $(BUILD)/demo $(BUILD)/crash_writer

$(BUILD)/%.o: src/%.cpp $(wildcard include/jq/*.h)
	@mkdir -p $(BUILD)
	$(CXX) $(CXXFLAGS) -c $< -o $@

$(BUILD)/test_queue: tests/test_queue.cpp $(LIB_OBJS) $(wildcard tests/*.h)
	$(CXX) $(CXXFLAGS) -Itests $< $(LIB_OBJS) -o $@

$(BUILD)/bench: bench/bench.cpp $(LIB_OBJS)
	$(CXX) $(CXXFLAGS) $< $(LIB_OBJS) -o $@

$(BUILD)/demo: examples/demo.cpp $(LIB_OBJS)
	$(CXX) $(CXXFLAGS) $< $(LIB_OBJS) -o $@

$(BUILD)/crash_writer: examples/crash_writer.cpp $(LIB_OBJS)
	$(CXX) $(CXXFLAGS) $< $(LIB_OBJS) -o $@

test: $(BUILD)/test_queue
	./$(BUILD)/test_queue

# SIGKILL a writer at random moments; verify no acknowledged enqueue is lost.
crash: $(BUILD)/crash_writer
	bash tests/crash_test.sh

# Rebuild everything under ThreadSanitizer / AddressSanitizer+UBSan and run the tests.
tsan:
	$(MAKE) clean-san
	$(CXX) -std=c++17 -O1 -g -pthread -fsanitize=thread -Iinclude -Itests \
	  tests/test_queue.cpp $(LIB_SRCS) -o $(BUILD)/test_tsan
	./$(BUILD)/test_tsan

asan:
	$(MAKE) clean-san
	$(CXX) -std=c++17 -O1 -g -pthread -fsanitize=address,undefined -fno-omit-frame-pointer \
	  -Iinclude -Itests tests/test_queue.cpp $(LIB_SRCS) -o $(BUILD)/test_asan
	./$(BUILD)/test_asan

clean-san:
	@mkdir -p $(BUILD)
	@rm -f $(BUILD)/test_tsan $(BUILD)/test_asan

bench: $(BUILD)/bench
	./$(BUILD)/bench

demo: $(BUILD)/demo
	./$(BUILD)/demo

clean:
	rm -rf $(BUILD)
