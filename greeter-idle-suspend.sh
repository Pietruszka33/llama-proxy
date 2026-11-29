#!/usr/bin/env bash
set -u
IDLE_SECS="${IDLE_SECS:-300}"   # 15 minut bezczynności

have_dm() {
  systemctl is-active sddm plasmalogin 2>/dev/null | grep -q '^active'
}

have_user_session() {
  local s t
  for s in $(loginctl list-sessions --no-legend --plain 2>/dev/null | awk '{print $1}'); do
    t=$(loginctl show-session "$s" -p Type 2>/dev/null | cut -d= -f2)
    [ "$t" = "user" ] && return 0
  done
  return 1
}

devices=(/dev/input/event*)
[ -e "${devices[0]:-}" ] || devices=()

while true; do
  if have_dm && ! have_user_session; then
    if [ "${#devices[@]}" -gt 0 ]; then
      # blokuje się, dopóki nie pojawi się event na jakimś urządzeniu
      timeout "$IDLE_SECS" tail -q -f "${devices[@]}" >/dev/null 2>&1
    else
      sleep "$IDLE_SECS"
    fi
    # ostateczna weryfikacja, żeby nie uspać tuż przed/po logowaniu
    if have_dm && ! have_user_session; then
      systemctl suspend
    fi
  else
    sleep 5
  fi
done
