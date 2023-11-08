
# 初步实现MimicDispatcherServlet

## 添加MimicFrameworkServlet用来初始化Spring容器

## 测试MimicDispatcherServlet

# 添加模拟Spring MVC的必要功能

## 在@WebServlet注解里面添加@WebInitParam和loadOnStartup

## 定义@WebEnlistServlet和@WebEnlistservlets注解

## 重写MimicServlet初始化流程

### 新增MimicGenericComponentScanner类

### 重写ServletManagerImpl

## 重新测试MimicDispatcherServlet

# 实现MimicDispatcherSevlet到目标方法的调用链

## 定义MimicHandlerMethodManager来维护映射关系

## 调用链的简易实现

## 添加Converter功能

## 给MimicServlet添加init生命周期