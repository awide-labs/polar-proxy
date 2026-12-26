#!/bin/bash
set -euo pipefail

# A lot of Makefiles here do not respect CFLAGS/CXXFLAGS or can't handle multiword
# CC/CXX. So use wrapper

# Set standart because c23 has `bool keyword` conflicts 
name="$(basename "$0")"
case "$name" in
    gcc) real=/usr/bin/gcc; std="-std=gnu17" ;;
    g++) real=/usr/bin/g++; std="-std=gnu++17" ;;
    *)
        echo "cc-wrapper: must be invoked as 'gcc' or 'g++' (got '$name')" >&2
        exit 1
        ;;
esac

if [ "${USE_CCACHE:-0}" = "1" ]; then
    exec ccache "$real" "$std" "$@"
else
    exec "$real" "$std" "$@"
fi
