// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package org.apache.doris.nereids.trees.expressions.functions.generator;

import org.apache.doris.catalog.FunctionSignature;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.functions.AlwaysNullable;
import org.apache.doris.nereids.trees.expressions.functions.ComputePrecision;
import org.apache.doris.nereids.trees.expressions.shape.UnaryExpression;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.NullType;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;

import java.util.List;

/** Single-array UNNEST. The analyzer lowers it to EXPLODE before planning. */
public class Unnest extends TableGeneratingFunction
        implements UnaryExpression, AlwaysNullable, ComputePrecision {

    public Unnest(Expression array) {
        super("unnest", array);
    }

    @Override
    public Unnest withChildren(List<Expression> children) {
        Preconditions.checkArgument(children.size() == 1);
        return new Unnest(children.get(0));
    }

    @Override
    public List<FunctionSignature> getSignatures() {
        DataType type = child().getDataType();
        if (type.isNullType()) {
            type = ArrayType.of(NullType.INSTANCE);
        }
        if (!(type instanceof ArrayType)) {
            throw new AnalysisException("UNNEST requires an ARRAY argument, got " + type.toSql());
        }
        return ImmutableList.of(FunctionSignature.ret(((ArrayType) type).getItemType()).args(type));
    }

    @Override
    public FunctionSignature computePrecision(FunctionSignature signature) {
        return signature;
    }

    @Override
    public boolean isConstant() {
        return false;
    }
}
