# These are gtest-discovered CTest names. Apply scheduling weights after
# discovery so direct gtest runs and the 60-second timeout stay unchanged.
# Use a shared RESOURCE_LOCK (`ooc_io`) rather than RUN_SERIAL TRUE so I/O-heavy
# OOC spill/recovery tests serialize only against each other while unrelated CPU
# tests continue running across all available cores, and keep PROCESSORS <= 4
# so 4-vCPU CI runners still retain parallelism where possible.
foreach(test_name IN LISTS sql_ooc_fuzzer_test_TESTS)
    if(test_name MATCHES "ReplayCommittedRegressionFiles/.*wal_recovery_same_page_evict_thrash")
        # A single stateful replay, including recovery with a tiny page pool.
        # Concurrent heavy spill workloads make it take several times longer.
        set_tests_properties("${test_name}" PROPERTIES
                             RESOURCE_LOCK ooc_io
                             PROCESSORS 2)
    elseif(test_name MATCHES "OocBigTxnTest")
        set_tests_properties("${test_name}" PROPERTIES
                             RESOURCE_LOCK ooc_io
                             PROCESSORS 4)
    elseif(test_name MATCHES "SeededSessionsShard(12|21)$")
        set_tests_properties("${test_name}" PROPERTIES PROCESSORS 4)
    elseif(test_name MATCHES "SeededSessionsShard|OocQueryFlavorTest")
        set_tests_properties("${test_name}" PROPERTIES PROCESSORS 2)
    endif()
endforeach()
foreach(test_name IN LISTS sql_oracle_fuzzer_test_TESTS)
    if(test_name MATCHES "PlanFeedbackTest")
        set_tests_properties("${test_name}" PROPERTIES PROCESSORS 2)
    endif()
endforeach()
