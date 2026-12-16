import { useQueryClient } from '@tanstack/react-query'
import { PropsWithChildren, useEffect, useState } from 'react'

import { STORAGE_DEVICES_QUERY_KEY } from '@/repository'
import { socket } from '@/socket'
import { StorageInventoryResponse } from '@/types'

interface Props extends PropsWithChildren {}

const WebSocketContext: React.FC<Props> = ({ children }) => {
  const [_, setIsConnected] = useState(socket.connected)
  const queryClient = useQueryClient()

  useEffect(() => {
    function onConnect() {
      setIsConnected(true)
    }

    function onDisconnect() {
      setIsConnected(false)
    }

    function onStorageDevicesUpdated(inventory: StorageInventoryResponse) {
      queryClient.setQueryData(STORAGE_DEVICES_QUERY_KEY, inventory)
    }

    socket.on('connect', onConnect)
    socket.on('disconnect', onDisconnect)
    socket.on('storage-devices-updated', onStorageDevicesUpdated)

    return () => {
      socket.off('connect', onConnect)
      socket.off('disconnect', onDisconnect)
      socket.off('storage-devices-updated', onStorageDevicesUpdated)
    }
  }, [queryClient])

  return children
}

export default WebSocketContext
