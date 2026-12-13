package com.github.yashwanth.kafka.connect.servicenow.utils;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.stream.Collectors;

public class TableId {
    private final String tableName;
    private final String tableAlias;
    private final String configName;

    private TableId(String tableName, String tableAlias) {
        Objects.requireNonNull(tableName);

        this.tableName = tableName;
        this.tableAlias = tableAlias;
        this.configName = (tableAlias != null && !tableAlias.isEmpty()) ?
                tableAlias : tableName;
    }

    public String getTableName() { return this.tableName; }
    public String getTableAlias() { return this.tableAlias; }
    public String getConfigName() { return this.configName; }

    private List<String> names() {
        if(tableAlias == null || tableAlias.equals(tableName)) {
            return Collections.singletonList(tableName);
        }
        return Arrays.asList(tableAlias, tableName);
    }

    public static final String tableSeparator = ",";
    public static final String aliasSeparator = ":";

    public static List<String> findDuplicateNames(List<TableId> tableIdList) {
        // get all names
        List<String> allNames = tableIdList.stream()
                .flatMap(t -> t.names().stream())
                .toList();

        // return all the duplicate names that appeared more than once
        return allNames.stream()
                .collect(Collectors.groupingBy(Function.identity(), Collectors.counting()))
                .entrySet().stream()
                .filter(e -> e.getValue() > 1)
                .map(Map.Entry::getKey)
                .collect(Collectors.toList());
    }

    public static List<TableId> getTableIds(String tableNamesRaw) {
        Objects.requireNonNull(tableNamesRaw);

        // no empty strings
        String[] tableNames = split(
                tableNamesRaw,
                tableSeparator
        );

        List<TableId> tableIdList = new ArrayList<>();
        for(String table: tableNames) {
            // only first two non-empty strings are considered
            // first one will be actual table name
            // second one will be alias table name
            String[] tableAlias = split(table, aliasSeparator);

            // tablesAlias will be empty if it only contains the ':' character
            // we will just ignore that thing and continue processing
            if(tableAlias.length == 0) continue;

            String tableName = tableAlias[0];
            String tableAliasName = tableAlias.length > 1? tableAlias[1] : null;

            TableId tableId = new TableId(tableName, tableAliasName);
            tableIdList.add(tableId);
        }

        return tableIdList;
    }

    /**
     * Split the values by the given delimiter.
     * Removes leading and trailing spaces and returns non-empty strings
     * @return array
     */
    private static String[] split(String values, String delimiter) {
        return Arrays.stream(values.split(delimiter))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toArray(String[]::new);
    }
}
