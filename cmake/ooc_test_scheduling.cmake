# These are gtest-discovered CTest names. Apply scheduling weights after
# discovery so direct gtest runs and the 60-second timeout stay unchanged.
foreach(test_name IN LISTS sql_ooc_fuzzer_test_TESTS)
    if(test_name MATCHES "ReplayCommittedRegressionFiles/.*wal_recovery_same_page_evict_thrash")
        # A single stateful replay, including recovery with a tiny page pool.
        # Concurrent spill workloads make it take several times longer.
        set_tests_properties("${test_name}" PROPERTIES RUN_SERIAL TRUE)
    elseif(test_name MATCHES "OocBigTxnTest|SeededSessionsShard(12|21)$")
        set_tests_properties("${test_name}" PROPERTIES PROCESSORS 8)
    elseif(test_name MATCHES "SeededSessionsShard|OocQueryFlavorTest")
        set_tests_properties("${test_name}" PROPERTIES PROCESSORS 4)
    endif()
endforeach()
foreach(test_name IN LISTS sql_oracle_fuzzer_test_TESTS)
    if(test_name MATCHES "PlanFeedbackTest")
        set_tests_properties("${test_name}" PROPERTIES PROCESSORS 3)
    endif()
endforeach()
