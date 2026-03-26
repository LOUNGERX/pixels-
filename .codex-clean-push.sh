set -euo pipefail
cd /home/lounger/pixels
git stash push -u -m "codex-temp-before-clean-push-20260326" >/tmp/codex_stash.out || true
cat > .gitignore <<'EOF'
.idea/
.vscode/
.DS_Store

build/
target/
tmp/
logs/
.mvn/
/mvn/

*.bak
*~
*.iml
*.classpath*
*.class
*.log
*.o
*.so
*.jar
*.zip
*.deb
*.tar.xz

TestParams.java
core-site.xml
hdfs-site.xml
mvnw.cmd
package-info.java
resources/*.xml

*/cmake-build-debug/
*/cmake-build-release/
cpp/pixels-retina/third_party/

!CMakeLists.txt
!*/CMakeLists.txt
EOF
orig_msg=$(git log -1 --pretty=%B)
git checkout --orphan clean-main >/tmp/codex_orphan.out 2>&1
git rm -rf --cached . >/tmp/codex_rm.out 2>&1 || true
git add .
git commit -m "$orig_msg" >/tmp/codex_commit.out
new_commit=$(git rev-parse HEAD)
git branch -M clean-main main
git push -u origin main >/tmp/codex_push.out 2>&1
printf "STASH:\n" && cat /tmp/codex_stash.out
printf "\nCOMMIT:%s\n" "$new_commit"
printf "\nPUSH:\n" && cat /tmp/codex_push.out
