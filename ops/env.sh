# Prints what a result depends on (JQ-38): the commit, the machine, Docker, Postgres, Java and the run's settings.
# Sourced by the chaos and benchmark scripts, which call print_env once the stack is up; it needs their sql and compose.
print_env() {
  local dirty="" mem cpu os
  git diff --quiet HEAD 2>/dev/null || dirty=" + uncommitted changes"
  cpu=$(sysctl -n machdep.cpu.brand_string 2>/dev/null || grep -m1 'model name' /proc/cpuinfo | cut -d: -f2- | sed 's/^ //')
  mem=$(( $(sysctl -n hw.memsize 2>/dev/null || awk '/MemTotal/ { print $2 * 1024 }' /proc/meminfo) / 1073741824 ))
  os=$(sw_vers -productVersion 2>/dev/null | sed 's/^/macOS /' || uname -sr)
  echo "environment"
  echo "  commit    $(git rev-parse --short HEAD)$dirty"
  echo "  date      $(date '+%Y-%m-%d %H:%M %Z')"
  echo "  host      $cpu, $mem GB, $os"
  echo "  docker    $(docker version --format '{{.Server.Version}}'), $(docker info --format '{{.NCPU}} CPUs and {{.MemTotal}}' | awk '{ printf "%s %s %s %.1f GB", $1, $2, $3, $4 / 1073741824 }') for containers"
  echo "  postgres  $(sql 'SHOW server_version' | head -1)"
  echo "  java      $(compose exec -T app java -version 2>&1 | head -1)"
  echo "  app       pool of $(awk '/maximum-pool-size/ { print $2 }' src/main/resources/application.yml) connections per instance; other settings as in src/main/resources/application.yml"
  echo "  settings  $*"
}
