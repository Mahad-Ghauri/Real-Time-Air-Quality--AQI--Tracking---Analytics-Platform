#!/usr/bin/env bash
# Open the AWS Console in your browser, already signed in, using the `aws login --profile aqi`
# session (no password or sign-in page). The one-time link is passed straight to the browser
# and never printed. The console session lasts up to 1 hour; run this again after that.
#
#   ./aws/scripts/console.sh                 # CloudFormation stacks (use "View in Infrastructure Composer" for the diagram)
#   ./aws/scripts/console.sh "athena/home?region=ap-southeast-2#/query-editor"   # any page of the Sydney console
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

require_cmd aws python3 open
require_login

DEST="https://${REGION}.console.aws.amazon.com/${1:-cloudformation/home?region=${REGION}#/stacks}"

link="$(awsr configure export-credentials --format process | python3 -I -c '
import json, sys, urllib.parse, urllib.request
c = json.load(sys.stdin)
session = json.dumps({"sessionId": c["AccessKeyId"], "sessionKey": c["SecretAccessKey"],
                      "sessionToken": c["SessionToken"]})
url = "https://signin.aws.amazon.com/federation?Action=getSigninToken&Session=" + urllib.parse.quote(session)
token = json.load(urllib.request.urlopen(url, timeout=30))["SigninToken"]
print("https://signin.aws.amazon.com/federation?Action=login&Issuer=aqi-project&Destination="
      + urllib.parse.quote(sys.argv[1], safe="") + "&SigninToken=" + token)' "$DEST")" \
  || die "could not create a sign-in link; run: aws login --profile $PROFILE"

open "$link"
ok "AWS Console opened in your browser (Region $REGION). Session lasts up to 1 hour."
