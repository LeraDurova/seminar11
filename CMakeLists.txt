cmake_minimum_required(VERSION 3.16)
project(seminar11tasks LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

set(BOOST_ROOT "C:/boost_1_87_0" CACHE PATH "Boost installation root")
include_directories(${BOOST_ROOT})

if(WIN32)
    set(PLATFORM_LIBS ws2_32 mswsock)
endif()

function(add_coroutine_target target source)
    add_executable(${target} ${source})
    if(PLATFORM_LIBS)
        target_link_libraries(${target} PRIVATE ${PLATFORM_LIBS})
    endif()
endfunction()

add_coroutine_target(task1_echo task1_echo_server.cpp)
add_coroutine_target(task2_mux task2_multiplexer.cpp)
add_coroutine_target(task3_bank task3_bank_account.cpp)
add_executable(seminar11tasks main.cpp)
