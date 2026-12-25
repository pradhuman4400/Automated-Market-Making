CC       ?= gcc
CXX      ?= g++
STD      ?= c++23
OPT      ?= -O3
ARCH     ?=
WARN     := -Wall -Wextra -Wpedantic -Wshadow -Wconversion -Wstrict-aliasing=2 -Werror
CFLAGS   := -std=c11 -O2 -Wall -Wextra -Werror -pthread -Ithird_party/custom-memory-allocator/include -Ithird_party/custom-memory-allocator/src
CXXFLAGS := -std=$(STD) $(OPT) $(ARCH) $(WARN) -Iinclude -Ithird_party/udp-binary-feed-handler/include -Ithird_party/udp-binary-feed-handler/src
TP_INCS  := -isystem third_party/custom-memory-allocator/include -isystem third_party/Lock-free-ring-buffer/include -isystem third_party/limit-order-book-engine/include
LDFLAGS  := -pthread

ifeq ($(OS),Windows_NT)
    EXE     := .exe
    LIBS    := -lws2_32
    MKDIR   := cmd /C if not exist build mkdir build
    RMDIR   := cmd /C if exist build rmdir /S /Q build
else
    EXE     :=
    LIBS    :=
    MKDIR   := mkdir -p build
    RMDIR   := rm -rf build
endif

BUILD        := build
MYALLOC_OBJS := $(BUILD)/myalloc_os.o $(BUILD)/myalloc_core.o
COMMON_OBJS  := $(BUILD)/socket.o $(BUILD)/alloc_guard.o $(MYALLOC_OBJS)
AMM_BIN      := $(BUILD)/amm_system$(EXE)
TEST_BIN     := $(BUILD)/test_amm$(EXE)

.PHONY: all test demo clean

all: $(AMM_BIN) $(TEST_BIN)

$(BUILD)/myalloc_os.o: third_party/custom-memory-allocator/src/os_platform.c
	$(MKDIR)
	$(CC) $(CFLAGS) -c $< -o $@

$(BUILD)/myalloc_core.o: third_party/custom-memory-allocator/src/allocator.c
	$(MKDIR)
	$(CC) $(CFLAGS) -c $< -o $@

$(BUILD)/socket.o: third_party/udp-binary-feed-handler/src/socket.cpp
	$(MKDIR)
	$(CXX) $(CXXFLAGS) -c $< -o $@

$(BUILD)/alloc_guard.o: src/alloc_guard.cpp include/amm/alloc_guard.hpp
	$(MKDIR)
	$(CXX) $(CXXFLAGS) -c $< -o $@

$(AMM_BIN): src/amm_system.cpp $(COMMON_OBJS) include/amm/*.hpp
	$(MKDIR)
	$(CXX) $(CXXFLAGS) $(TP_INCS) src/amm_system.cpp $(COMMON_OBJS) -o $@ $(LDFLAGS) $(LIBS)

$(TEST_BIN): tests/test_amm.cpp $(COMMON_OBJS) include/amm/*.hpp
	$(MKDIR)
	$(CXX) $(CXXFLAGS) $(TP_INCS) tests/test_amm.cpp $(COMMON_OBJS) -o $@ $(LDFLAGS) $(LIBS)

test: $(TEST_BIN)
	./$(TEST_BIN)

demo: $(AMM_BIN)
	./$(AMM_BIN) --mode record --capture capture.pktlog --messages 50000
	./$(AMM_BIN) --mode replay --capture capture.pktlog

clean:
	$(RMDIR)
