CXX ?= g++
CXXFLAGS ?= -std=c++11 -Wall -Wextra -Wpedantic -O2
CPPFLAGS += -I.
THREAD_FLAGS = -pthread
LIB = libMapReduceFramework.a
OBJECTS = MapReduceFramework.o Barrier.o

.PHONY: all test clean
all: $(LIB)

$(LIB): $(OBJECTS)
	$(AR) rcs $@ $^

%.o: %.cpp
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) $(THREAD_FLAGS) -MMD -MP -c $< -o $@

tests/mapreduce_tests: tests/mapreduce_tests.cpp $(LIB)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) $(THREAD_FLAGS) $< $(LIB) -o $@

test: tests/mapreduce_tests
	./tests/mapreduce_tests

clean:
	$(RM) $(LIB) $(OBJECTS) $(OBJECTS:.o=.d) tests/mapreduce_tests

-include $(OBJECTS:.o=.d)
