const express = require('express');
const http = require('http');
const socketIo = require('socket.io');
const path = require('path');

const app = express();
const server = http.createServer(app);
const io = socketIo(server, {
  cors: {
    origin: '*',
    methods: ['GET', 'POST']
  }
});

const PORT = process.env.PORT || 3000;

// Serve static files from the public directory
app.use(express.static(path.join(__dirname, 'public')));

// Global state to track active streams
// Keys: streamId, Values: { broadcasterId, streamName, peers: { socketId: { parentId, children: [] } } }
const streams = new Map();

// Helper to find a suitable parent peer in the P2P tree using BFS
function findParentForNewPeer(stream, excludePeerId) {
  const broadcasterId = stream.broadcasterId;
  const peers = stream.peers;
  const MAX_CHILDREN = 3;

  // Breadth-First Search queue starting from the broadcaster
  const queue = [broadcasterId];
  const visited = new Set([broadcasterId]);

  while (queue.length > 0) {
    const currentId = queue.shift();

    // Check if this node has available capacity
    let childrenCount = 0;
    if (currentId === broadcasterId) {
      // Count direct children of broadcaster (peers whose parentId is broadcasterId)
      childrenCount = Array.from(peers.values()).filter(p => p.parentId === broadcasterId).length;
    } else {
      const currentPeer = peers.get(currentId);
      if (currentPeer) {
        childrenCount = currentPeer.children.length;
      } else {
        continue; // Peer might have disconnected
      }
    }

    if (childrenCount < MAX_CHILDREN) {
      return currentId;
    }

    // Add children to the queue
    if (currentId === broadcasterId) {
      const directChildren = Array.from(peers.keys()).filter(pId => peers.get(pId).parentId === broadcasterId);
      for (const childId of directChildren) {
        if (!visited.has(childId) && childId !== excludePeerId) {
          visited.add(childId);
          queue.push(childId);
        }
      }
    } else {
      const currentPeer = peers.get(currentId);
      if (currentPeer && currentPeer.children) {
        for (const childId of currentPeer.children) {
          if (!visited.has(childId) && childId !== excludePeerId) {
            visited.add(childId);
            queue.push(childId);
          }
        }
      }
    }
  }

  // Fallback: in case of disconnects or edge cases, return broadcaster
  return broadcasterId;
}

// Helper to rebuild/repair the tree for a peer's downstream children
function healDownstreamPeers(streamId, disconnectedPeerId) {
  const stream = streams.get(streamId);
  if (!stream) return;

  const peers = stream.peers;
  const disconnectedPeer = peers.get(disconnectedPeerId);
  if (!disconnectedPeer) return;

  const children = [...disconnectedPeer.children];
  console.log(`[P2P Healing] Peer ${disconnectedPeerId} left. Re-routing children:`, children);

  // Remove the disconnected peer first to prevent cyclic routing
  peers.delete(disconnectedPeerId);

  // Re-route each child
  for (const childId of children) {
    const childPeer = peers.get(childId);
    if (!childPeer) continue;

    // Find new parent in the remaining tree
    const newParentId = findParentForNewPeer(stream, childId);
    console.log(`[P2P Healing] Re-routed child ${childId} to new parent ${newParentId}`);

    // Update state
    childPeer.parentId = newParentId;
    if (newParentId === stream.broadcasterId) {
      // Parent is broadcaster
    } else {
      const newParent = peers.get(newParentId);
      if (newParent) {
        newParent.children.push(childId);
      }
    }

    // Notify the child that they have a new parent and need to reconnect
    io.to(childId).emit('parent_changed', {
      newParentId: newParentId,
      isBroadcaster: newParentId === stream.broadcasterId
    });

    // Notify the tree visualization of the change
    io.in(streamId).emit('tree_updated', getTreeRepresentation(streamId));
  }
}

// Helper to get a serialized representation of the tree for frontend visualization
function getTreeRepresentation(streamId) {
  const stream = streams.get(streamId);
  if (!stream) return null;

  const nodes = [
    {
      id: stream.broadcasterId,
      name: 'Broadcaster (Root)',
      type: 'broadcaster',
      parentId: null
    }
  ];

  stream.peers.forEach((peer, peerId) => {
    nodes.push({
      id: peerId,
      name: `Peer-${peerId.substring(0, 4)}`,
      type: 'viewer',
      parentId: peer.parentId
    });
  });

  return nodes;
}

io.on('connection', (socket) => {
  console.log(`[Socket] Connection established: ${socket.id}`);

  // 1. BROADCASTER EVENTS
  socket.on('start_broadcast', ({ streamId, streamName }) => {
    console.log(`[Broadcast] Starting: ${streamId} by socket: ${socket.id} ("${streamName}")`);
    
    // Register the stream
    streams.set(streamId, {
      broadcasterId: socket.id,
      streamName: streamName || 'Live P2P Stream',
      peers: new Map() // socketId -> { parentId, children: [] }
    });

    socket.join(streamId);
    
    socket.emit('broadcast_ready', { streamId });
    io.emit('stream_list', Array.from(streams.keys()).map(id => ({ id, name: streams.get(id).streamName })));
  });

  // 2. VIEWER JOIN EVENTS
  socket.on('join_stream', ({ streamId }) => {
    console.log(`[Viewer] Join requested for stream ${streamId} by peer ${socket.id}`);
    
    const stream = streams.get(streamId);
    if (!stream) {
      socket.emit('stream_error', 'Stream not found or offline');
      return;
    }

    // A viewer cannot join their own stream as viewer
    if (stream.broadcasterId === socket.id) {
      socket.emit('stream_error', 'You are already broadcasting this stream.');
      return;
    }

    // Find parent in the P2P tree using BFS
    const parentId = findParentForNewPeer(stream, socket.id);
    console.log(`[P2P Tree] Assigned parent ${parentId} to child ${socket.id}`);

    // Register this peer
    const newPeer = {
      parentId: parentId,
      children: []
    };
    stream.peers.set(socket.id, newPeer);

    // Update parent's children array if parent is not the broadcaster
    if (parentId !== stream.broadcasterId) {
      const parentPeer = stream.peers.get(parentId);
      if (parentPeer) {
        parentPeer.children.push(socket.id);
      }
    }

    socket.join(streamId);

    // Tell the client who its parent is and initiate signaling
    socket.emit('join_success', {
      parentId: parentId,
      isBroadcaster: parentId === stream.broadcasterId,
      streamName: stream.streamName
    });

    // Notify all peers in the room to update their P2P tree visualization
    io.in(streamId).emit('tree_updated', getTreeRepresentation(streamId));
  });

  // 3. WEBRTC SIGNALING EVENTS (Relayed from Peer to Peer)
  // Direct signaling to specific peer
  socket.on('signal', ({ to, signal }) => {
    io.to(to).emit('signal', {
      from: socket.id,
      signal: signal
    });
  });

  // 4. CHAT MESSAGES
  socket.on('send_chat', ({ streamId, message, senderName }) => {
    io.in(streamId).emit('chat_message', {
      senderId: socket.id,
      senderName: senderName || `Peer-${socket.id.substring(0, 4)}`,
      message: message,
      timestamp: new Date().toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })
    });
  });

  // 5. DISCONNECT EVENTS
  socket.on('disconnect', () => {
    console.log(`[Socket] Disconnected: ${socket.id}`);

    // Check if the disconnected socket was a broadcaster
    for (const [streamId, stream] of streams.entries()) {
      if (stream.broadcasterId === socket.id) {
        console.log(`[Broadcast] Ended: ${streamId}`);
        io.in(streamId).emit('broadcast_ended');
        streams.delete(streamId);
        io.emit('stream_list', Array.from(streams.keys()).map(id => ({ id, name: streams.get(id).streamName })));
        return;
      }
    }

    // Check if the disconnected socket was a viewer in any stream
    for (const [streamId, stream] of streams.entries()) {
      if (stream.peers.has(socket.id)) {
        const peerInfo = stream.peers.get(socket.id);
        const parentId = peerInfo.parentId;

        // Remove from parent's child list
        if (parentId && parentId !== stream.broadcasterId) {
          const parentPeer = stream.peers.get(parentId);
          if (parentPeer) {
            parentPeer.children = parentPeer.children.filter(cId => cId !== socket.id);
          }
        }

        // Heal the tree for downstream peers
        healDownstreamPeers(streamId, socket.id);

        // Notify remaining peers to update tree visualization
        io.in(streamId).emit('tree_updated', getTreeRepresentation(streamId));
        return;
      }
    }
  });

  // 6. REQUEST ACTIVE STREAMS LIST
  socket.on('get_streams', () => {
    socket.emit('stream_list', Array.from(streams.keys()).map(id => ({ id, name: streams.get(id).streamName })));
  });
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`==================================================`);
  console.log(`🚀 P2P Streaming Server is running on port ${PORT}`);
  console.log(`🔗 Local Address: http://localhost:${PORT}`);
  console.log(`==================================================`);
});
