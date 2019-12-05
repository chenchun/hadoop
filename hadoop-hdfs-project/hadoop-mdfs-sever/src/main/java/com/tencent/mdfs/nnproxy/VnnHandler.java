package com.tencent.mdfs.nnproxy;

import com.tencent.mdfs.util.VnnHa;
import com.tencent.mdfs.util.VnnLogUtil;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;

public class VnnHandler implements InvocationHandler {

  private final Object target;

  public VnnHandler(Object target){
    this.target = target;
  }
  
  @Override
  public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
    VnnLogUtil.debug("before invoke:"+method.getName());
    try {
      Object result = method.invoke(target, args);  // 调用 target 的 method 方法
      return result;
    }catch (InvocationTargetException t) {
      VnnLogUtil.debug("after invoke failed:" + method.getName() );
        Throwable cause = t.getCause();
        if(VnnHa.refreshAddr(cause)){
          try {
            return method.invoke(target, args);
          }catch (Throwable e){
            VnnLogUtil.debug("after refreshAddr invoke failed again:" + method.getName() + e );
          }
        }
        if (cause != null) {
          VnnLogUtil.debug("throw excetion," + method.getName() + ":" + cause  );
          throw  cause;
        }
      throw t;
    }
  }
}
