#!/bin/bash

# Colors for output
GREEN='\033[0;32m'
BLUE='\033[0;34m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m' # No Color

echo -e "${BLUE}=================================================${NC}"
echo -e "${BLUE}       Spark Studies - DevOps Manager            ${NC}"
echo -e "${BLUE}=================================================${NC}"

# 0. Data Validation
DATA_DIR="data/financial/lending_club"
if [ ! -d "$DATA_DIR" ] || [ -z "$(ls -A $DATA_DIR)" ]; then
    echo -e "${YELLOW}Warning: Lending Club Data not found in $DATA_DIR${NC}"
    read -p "Do you want to download it now? (y/n): " download_choice
    if [[ "$download_choice" == "y" || "$download_choice" == "Y" ]]; then
        echo -e "${BLUE}Starting Download Script... (This may take a while)${NC}"
        # Ensure dependencies are installed or assume user has environment
        # Running the python script
        if python3 scripts/download_financial_data.py; then
            echo -e "${GREEN}Download Successful!${NC}"
        else
            echo -e "${RED}Download Failed. Please check logs.${NC}"
            exit 1
        fi
    else
        echo -e "${RED}Proceeding without data. Jobs may fail.${NC}"
    fi
fi


# Loop for continuous execution
while true; do
# 1. Select Theme
echo "Select the Theme you want to study:"
echo "1) Theme 1: Query Plans"
echo "2) Theme 2: Error Analysis"
echo "3) Theme 3: DAGs & Shuffle"
echo "4) Theme 4: Executor Tuning (Fat vs Thin)"
echo "5) Theme 5: Caching"
echo "6) Theme 6: Data Skew (Problem & AQE Fix)"
echo "7) Theme 7: Dynamic Partition Pruning (DPP)"
echo "8) Theme 8: Bucketing"
echo "9) Theme 9: Salting"
echo "0) Exit"

read -p "Enter your choice [0-9]: " theme_choice

if [[ "$theme_choice" == "0" ]]; then
    echo "Exiting."
    exit 0
fi

# Define Variables based on selection
DOCKER_FILE="docker-compose.yml" # Default
MASTER_CONTAINER="spark-master"  # Default
MASTER_URL="spark://spark-master:7077" # Default
JOB_FILE=""
THEME_NAME=""

case $theme_choice in
    1)
        THEME_NAME="Theme 1: Query Plans"
        JOB_FILE="/opt/spark/work-dir/theme_01_query_plans/job_01.py"
        ;;
    2)
        THEME_NAME="Theme 2: Error Analysis"
        echo -e "${YELLOW}Choose an error scenario:${NC}"
        echo "a) Error 1: Path Not Found"
        echo "b) Error 2: Column AnalysisException"
        echo "c) Error 3: UDF Failure"
        echo "d) Error 4: Driver OOM"
        echo "e) Error 5: Executor OOM"
        echo "f) Error 6: Serialization"
        read -p "Choice [a/b/c/d/e/f]: " sub_choice_2
        
        if [[ "$sub_choice_2" == "a" ]]; then
             JOB_FILE="/opt/spark/work-dir/theme_02_error_analysis/job_02_error_01_path.py"
             THEME_NAME="Theme 2: Error 1 (Path)"
        elif [[ "$sub_choice_2" == "b" ]]; then
             JOB_FILE="/opt/spark/work-dir/theme_02_error_analysis/job_02_error_02_column.py"
             THEME_NAME="Theme 2: Error 2 (Column)"
        elif [[ "$sub_choice_2" == "c" ]]; then
             JOB_FILE="/opt/spark/work-dir/theme_02_error_analysis/job_02_error_03_udf.py"
             THEME_NAME="Theme 2: Error 3 (UDF)"
        elif [[ "$sub_choice_2" == "d" ]]; then
             JOB_FILE="/opt/spark/work-dir/theme_02_error_analysis/job_02_error_04_driver_oom.py"
             THEME_NAME="Theme 2: Error 4 (Driver OOM)"
        elif [[ "$sub_choice_2" == "e" ]]; then
             JOB_FILE="/opt/spark/work-dir/theme_02_error_analysis/job_02_error_05_executor_oom.py"
             THEME_NAME="Theme 2: Error 5 (Executor OOM)"
        elif [[ "$sub_choice_2" == "f" ]]; then
             JOB_FILE="/opt/spark/work-dir/theme_02_error_analysis/job_02_error_06_serialization.py"
             THEME_NAME="Theme 2: Error 6 (Serialization)"
        else
             echo -e "${RED}Invalid choice.${NC}"
             exit 1
        fi
        ;;
    3)
        THEME_NAME="Theme 3: DAGs"
        JOB_FILE="/opt/spark/work-dir/theme_03_dags/job_03.py"
        ;;
    4)
        THEME_NAME="Theme 4: Executor Tuning"
        echo -e "${YELLOW}Theme 4 has two scenarios. Which one?${NC}"
        echo "a) Fat Executors (1 Executor, 4 Cores)"
        echo "b) Thin Executors (4 Executors, 1 Core)"
        read -p "Choice [a/b]: " sub_choice
        if [[ "$sub_choice" == "a" ]]; then
            DOCKER_FILE="docker-compose.fat.yml"
            MASTER_CONTAINER="spark-master-fat"
            MASTER_URL="spark://spark-master-fat:7077"
            THEME_NAME="Theme 4: Executor Tuning (Fat)"
        elif [[ "$sub_choice" == "b" ]]; then
            DOCKER_FILE="docker-compose.thin.yml"
            MASTER_CONTAINER="spark-master-thin"
            MASTER_URL="spark://spark-master-thin:7077"
            THEME_NAME="Theme 4: Executor Tuning (Thin)"
        else
            echo -e "${RED}Invalid choice.${NC}"
            exit 1
        fi
        JOB_FILE="/opt/spark/work-dir/theme_04_executor_tuning/job_04.py"
        ;;
    5)
        THEME_NAME="Theme 5: Caching"
        echo -e "${YELLOW}Theme 5 has two scenarios. Which one?${NC}"
        echo "a) No Cache (Double Computation)"
        echo "b) With Cache (Reuse Memory)"
        read -p "Choice [a/b]: " sub_choice_5
        if [[ "$sub_choice_5" == "a" ]]; then
             JOB_FILE="/opt/spark/work-dir/theme_05_caching/job_05a_no_cache.py"
             THEME_NAME="Theme 5: Caching (No Cache)"
        elif [[ "$sub_choice_5" == "b" ]]; then
             JOB_FILE="/opt/spark/work-dir/theme_05_caching/job_05b_with_cache.py"
             THEME_NAME="Theme 5: Caching (With Cache)"
        else
             echo -e "${RED}Invalid choice.${NC}"
             exit 1
        fi
        ;;
    6)
        THEME_NAME="Theme 6: Data Skew"
        # Use Fat Cluster (4 Cores) to allow AQE to demonstrate parallelization better than Default (2 Cores)
        DOCKER_FILE="docker-compose.fat.yml"
        MASTER_CONTAINER="spark-master-fat"
        MASTER_URL="spark://spark-master-fat:7077"
        
        echo -e "${YELLOW}Theme 6 has two scenarios. Which one?${NC}"
        echo "a) Skew Problem (AQE Off - Stragglers)"
        echo "b) Skew Fixed (AQE On - Optimized)"
        read -p "Choice [a/b]: " sub_choice_6
        if [[ "$sub_choice_6" == "a" ]]; then
             JOB_FILE="/opt/spark/work-dir/theme_06_data_skew/job_06a_skew_problem.py"
             THEME_NAME="Theme 6: Skew Problem (Stragglers)"
        elif [[ "$sub_choice_6" == "b" ]]; then
             JOB_FILE="/opt/spark/work-dir/theme_06_data_skew/job_06b_skew_fixed.py"
             THEME_NAME="Theme 6: Skew Fixed (Optimized)"
        else
             echo -e "${RED}Invalid choice.${NC}"
             exit 1
        fi
        ;;
    7)
        THEME_NAME="Theme 7: DPP"
        JOB_FILE="/opt/spark/work-dir/theme_07_dpp/job_07.py"
        ;;
    8)
        THEME_NAME="Theme 8: Bucketing"
        JOB_FILE="/opt/spark/work-dir/theme_08_bucketing/job_08.py"
        ;;
    9)
        THEME_NAME="Theme 9: Salting"
        JOB_FILE="/opt/spark/work-dir/theme_09_salting/job_09.py"
        ;;

    *)
        echo -e "${RED}Invalid Theme.${NC}"
        exit 1
        ;;
esac

echo -e "\n${GREEN}Selected: $THEME_NAME${NC}"

# 2. Check and Start Cluster
echo -e "${BLUE}Checking Docker Cluster...${NC}"

# Check if the specific container is running
    echo -e "${YELLOW}Cluster not running. Ensuring clean state...${NC}"
    
    # Force remove specific containers based on the selected scenario
    if [[ "$DOCKER_FILE" == "docker-compose.fat.yml" ]]; then
        docker rm -f spark-master-fat spark-worker-fat spark-history-server-fat > /dev/null 2>&1
    elif [[ "$DOCKER_FILE" == "docker-compose.thin.yml" ]]; then
        docker rm -f spark-master-thin spark-worker-1 spark-worker-2 spark-worker-3 spark-worker-4 spark-history-server-thin > /dev/null 2>&1
    else
        docker rm -f spark-master spark-worker spark-history-server > /dev/null 2>&1
    fi
    
    # Also run standard down for network cleanup
    docker-compose -f $DOCKER_FILE down --remove-orphans > /dev/null 2>&1
    
    echo -e "${YELLOW}Starting cluster with $DOCKER_FILE...${NC}"
    docker-compose -f $DOCKER_FILE up -d
    if [ $? -eq 0 ]; then
        echo -e "${GREEN}Cluster started successfully!${NC}"
        echo "Waiting 5 seconds for Spark to initialize..."
        sleep 5
    else
        echo -e "${RED}Failed to start cluster.${NC}"
        exit 1
    fi

# 3. Ask to Execute Job
echo -e "\n${YELLOW}Do you want to execute the Spark Job for this theme?${NC}"
echo "Job File: $JOB_FILE"
read -p "Execute? (y/n): " run_job

if [[ "$run_job" == "y" || "$run_job" == "Y" ]]; then
    echo -e "${BLUE}Submitting Job to $MASTER_CONTAINER...${NC}"
    
    if [[ "$DOCKER_FILE" == "docker-compose.thin.yml" ]]; then
        # Thin executors have only 768MB, default 1GB won't fit
        docker exec -it $MASTER_CONTAINER /opt/spark/bin/spark-submit \
            --master $MASTER_URL \
            --conf spark.ui.port=4040 \
            --conf spark.driver.bindAddress=0.0.0.0 \
            --conf spark.executor.memory=512m \
            $JOB_FILE
    else
        docker exec -it $MASTER_CONTAINER /opt/spark/bin/spark-submit \
            --master $MASTER_URL \
            --conf spark.ui.port=4040 \
            --conf spark.driver.bindAddress=0.0.0.0 \
            $JOB_FILE
    fi
        
    echo -e "\n${GREEN}Job Finished.${NC}"
    
    # Show History Server URL
    HISTORY_PORT="18080"
    if [[ "$DOCKER_FILE" == "docker-compose.fat.yml" ]]; then
        HISTORY_PORT="18081"
    elif [[ "$DOCKER_FILE" == "docker-compose.thin.yml" ]]; then
        HISTORY_PORT="18082"
    fi
    
    echo -e "${BLUE}You can verify the history at: http://localhost:$HISTORY_PORT${NC}"

else
    echo "Skipping execution."
fi


    # 4. Loop Control
    echo -e "\n${BLUE}=================================================${NC}"
    read -p "Do you want to choose another exercise? (y/n): " continue_choice
    echo -e "${NC}"
    
    if [[ "$continue_choice" != "y" && "$continue_choice" != "Y" ]]; then
        echo -e "${GREEN}All Done. Happy Studying!${NC}"
        break
    fi
    echo -e "\n"
done
