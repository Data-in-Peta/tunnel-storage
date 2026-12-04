# storage-tunnel: short command names (server, storage, client).
case ":$PATH:" in
  *:/opt/storage-tunnel/bin:*) ;;
  *) PATH="$PATH:/opt/storage-tunnel/bin" ;;
esac
