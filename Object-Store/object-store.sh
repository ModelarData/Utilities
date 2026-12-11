# This Bash/ZSH script simplifies running tests that use Azurite and/or Silo.
# It purposely does not have a #! as it is written to work with Bash and ZSH.
set -e


# Variables.
AZURITE_FOLDER=
AZURITE_PID=
SILO_FOLDER=
SILO_PID=


# Functions.
# Azurite Blob: http://127.0.0.1:10000.
# Azurite Queue: http://127.0.0.1:10001.
# Azurite Table: http://127.0.0.1:10002.
start_azurite() {
    print_arrow_message "Start Azurite"
    AZURITE_FOLDER=$(mktemp -d)
    azurite -l "$AZURITE_FOLDER" --silent --skipApiVersionCheck &
    AZURITE_PID=$!
    sleep 1 # Simple way to ensure Azurite has time to start.
    az storage container create -n modelardb --connection-string 'DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;QueueEndpoint=http://127.0.0.1:10001/devstoreaccount1;'
    echo
}

stop_azurite() {
    print_arrow_message "Stop Azurite"
    if [ ! -z "$AZURITE_FOLDER" ]
    then
	kill "$AZURITE_PID"
	sleep 1 # Simple way to ensure Azurite has time to write.
	rm -rf "$AZURITE_FOLDER"
    fi
    echo
}

# Silo API: http://127.0.0.1:9000.
# Silo WebUI: http://127.0.0.1:9001.
start_silo() {
    print_arrow_message "Start Silo"
    SILO_FOLDER=$(mktemp -d)
    silo server "$SILO_FOLDER" --console-address :9001 &
    SILO_PID=$!
    sleep 5 # Simple way to ensure Silo has time to start.
    AWS_ACCESS_KEY_ID=minioadmin AWS_SECRET_ACCESS_KEY=minioadmin aws s3 mb s3://modelardb --endpoint-url http://127.0.0.1:9000
    echo
}

stop_silo() {
    print_arrow_message "Stop Silo"
    if [ ! -z "$SILO_FOLDER" ]
    then
	kill "$SILO_PID"
	sleep 1 # Simple way to ensure Silo has time to write.
	rm -rf "$SILO_FOLDER"
    fi
    echo
}

print_error_message() {
    printf "\033[1;31mERROR: \033[39m%s\n" "$1"
}

print_arrow_message() {
  printf "\033[1;92m==> \033[39m%s \033[m\n" "$1"
}

check_for_dependencies() {
    if [[ -n $ZSH_VERSION ]]; then
	if builtin whence -p azurite az silo aws &> /dev/null; then
	    return # Returns as all dependencies are installed and the shell is ZSH.
	fi
    elif [[ -n $BASH_VERSION ]]; then
	if builtin type -P azurite az silo aws &> /dev/null; then
	    return # Returns as all dependencies are installed and the shell is Bash.
	fi
    fi
    print_error_message "Requires Bash or ZSH and azurite, az, silo, and aws."
    return 1
}

# Main.
check_for_dependencies

trap 'stop_azurite; stop_silo' EXIT

start_azurite
start_silo

print_arrow_message "Waiting"
echo "Started object stores, press enter to stop."
read
