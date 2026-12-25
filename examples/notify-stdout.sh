#!/bin/sh
# Example notify command: pgyield serve --notify-cmd ./examples/notify-stdout.sh
# The event text arrives on stdin; PGYIELD_EVENT_KIND is start/end/error/stall/limit/info/pause.
# Replace the echo with a call to your chat or paging service. Keep the token in an environment variable,
# not in this file.
text=$(cat)
echo "[$PGYIELD_EVENT_KIND] $text"
