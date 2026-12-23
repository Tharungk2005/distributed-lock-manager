# Distributed Lock Manager over TCP sockets
#   make            build everything into bin/
#   make test       unit tests + end-to-end test suite
#   make bench      run the benchmark and draw graphs
#   make demo       run the scripted demonstration
#   make tsan       build with ThreadSanitizer into bin-tsan/ and run the tests
#   make clean

CXX      ?= g++
CXXFLAGS ?= -std=c++17 -O2 -g -Wall -Wextra -Wpedantic
override CXXFLAGS += -Iinclude -pthread -MMD -MP
override LDFLAGS += -pthread

BUILD ?= build
BIN   ?= bin

COMMON_OBJS = $(BUILD)/logger.o $(BUILD)/net.o $(BUILD)/protocol.o
CORE_OBJS   = $(BUILD)/lock_manager.o $(BUILD)/wait_for_graph.o $(BUILD)/journal.o

SERVER_OBJS = $(BUILD)/main_server.o $(BUILD)/server.o $(CORE_OBJS) $(COMMON_OBJS)
CLIENT_OBJS = $(BUILD)/main_client.o $(BUILD)/client.o $(COMMON_OBJS)
BENCH_OBJS  = $(BUILD)/bench_client.o $(COMMON_OBJS)
UNIT_OBJS   = $(BUILD)/unit_tests.o $(CORE_OBJS) $(COMMON_OBJS)

TARGETS = $(BIN)/lock_server $(BIN)/lock_client $(BIN)/lock_bench $(BIN)/unit_tests

.PHONY: all test unit e2e bench demo tsan clean

all: $(TARGETS)

$(BIN)/lock_server: $(SERVER_OBJS) | $(BIN)
	$(CXX) $(CXXFLAGS) -o $@ $^ $(LDFLAGS)

$(BIN)/lock_client: $(CLIENT_OBJS) | $(BIN)
	$(CXX) $(CXXFLAGS) -o $@ $^ $(LDFLAGS)

$(BIN)/lock_bench: $(BENCH_OBJS) | $(BIN)
	$(CXX) $(CXXFLAGS) -o $@ $^ $(LDFLAGS)

$(BIN)/unit_tests: $(UNIT_OBJS) | $(BIN)
	$(CXX) $(CXXFLAGS) -o $@ $^ $(LDFLAGS)

$(BUILD)/%.o: src/%.cpp | $(BUILD)
	$(CXX) $(CXXFLAGS) -c -o $@ $<

$(BUILD)/%.o: tests/%.cpp | $(BUILD)
	$(CXX) $(CXXFLAGS) -c -o $@ $<

$(BUILD) $(BIN):
	mkdir -p $@

unit: $(BIN)/unit_tests
	./$(BIN)/unit_tests

e2e: all
	python3 tests/run_tests.py --bin-dir $(BIN)

test: unit e2e

bench: all
	python3 scripts/run_benchmark.py
	python3 scripts/plot_results.py

demo: all
	bash scripts/demo.sh all

# ThreadSanitizer build: detects data races at run time. `setarch -R`
# disables ASLR, which TSan needs on recent kernels ("unexpected memory mapping").
tsan:
	$(MAKE) BUILD=build-tsan BIN=bin-tsan CXXFLAGS="-std=c++17 -O1 -g -fsanitize=thread" LDFLAGS="-fsanitize=thread"
	setarch $$(uname -m) -R ./bin-tsan/unit_tests
	setarch $$(uname -m) -R python3 tests/run_tests.py --bin-dir bin-tsan --timeout-scale 4 --report results/e2e_tsan_run.md

clean:
	rm -rf build build-tsan bin bin-tsan

-include $(wildcard $(BUILD)/*.d)
