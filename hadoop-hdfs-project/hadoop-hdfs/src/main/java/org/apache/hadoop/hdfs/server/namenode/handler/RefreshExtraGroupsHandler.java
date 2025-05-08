package org.apache.hadoop.hdfs.server.namenode.handler;

import org.apache.hadoop.ipc.RefreshHandler;
import org.apache.hadoop.ipc.RefreshResponse;
import org.apache.hadoop.security.Groups;

public class RefreshExtraGroupsHandler implements RefreshHandler {
    private final String reloadCommand = "reloadExtraGroups";


    public RefreshExtraGroupsHandler() {
    }

    @Override
    public RefreshResponse handleRefresh(String identifier, String[] args) {
        if (reloadCommand.equals(identifier)) {
            Groups.getUserToGroupsMappingService().refreshExtraGroups();
        }
        return RefreshResponse.successResponse();
    }
}
