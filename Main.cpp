/*
 * @author: YuZhangWang
 * @date: 2022-02-13 17:31:03
 * @link: https://yuzhang.wang/
 */

#include <chrono>
#include <condition_variable>
#include <fstream>
#include <iostream>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

namespace
{
constexpr int MaximumThreadCount = 256;

struct ThreadInfo
{
    int SerialNumber;
    char EntityType;
    double DelaySeconds;
    double PersistSeconds;
};

class ReaderWriterCoordinator
{
public:
    void EnterRead()
    {
        std::unique_lock<std::mutex> Lock(StateMutex);
        StateChanged.wait(Lock,
                          [this]()
                          {
                              return !IsWriterActive;
                          });
        ++ActiveReaderCount;
    }

    void LeaveRead()
    {
        std::lock_guard<std::mutex> Lock(StateMutex);
        --ActiveReaderCount;
        if (ActiveReaderCount == 0)
        {
            StateChanged.notify_all();
        }
    }

    void EnterWrite()
    {
        std::unique_lock<std::mutex> Lock(StateMutex);
        ++WaitingWriterCount;
        StateChanged.wait(Lock,
                          [this]()
                          {
                              return !IsWriterActive && ActiveReaderCount == 0;
                          });
        --WaitingWriterCount;
        IsWriterActive = true;
    }

    void LeaveWrite()
    {
        std::lock_guard<std::mutex> Lock(StateMutex);
        IsWriterActive = false;
        StateChanged.notify_all();
    }

private:
    std::mutex StateMutex;
    std::condition_variable StateChanged;
    int ActiveReaderCount = 0;
    int WaitingWriterCount = 0;
    bool IsWriterActive = false;
};

std::mutex OutputMutex;

void PrintMessage(const std::string& Message)
{
    std::lock_guard<std::mutex> Lock(OutputMutex);
    std::cout << Message << '\n';
}

std::chrono::milliseconds ToMilliseconds(double Seconds)
{
    const double SafeSeconds = Seconds < 0.0 ? 0.0 : Seconds;
    return std::chrono::milliseconds(static_cast<long long>(SafeSeconds * 1000.0));
}

void RunReader(ReaderWriterCoordinator& Coordinator, const ThreadInfo& Info)
{
    std::this_thread::sleep_for(ToMilliseconds(Info.DelaySeconds));
    PrintMessage("读线程 " + std::to_string(Info.SerialNumber) + " 发出读请求。");

    Coordinator.EnterRead();
    PrintMessage("读线程 " + std::to_string(Info.SerialNumber) + " 开始读文件。");
    std::this_thread::sleep_for(ToMilliseconds(Info.PersistSeconds));
    PrintMessage("读线程 " + std::to_string(Info.SerialNumber) + " 结束读文件。");
    Coordinator.LeaveRead();
}

void RunWriter(ReaderWriterCoordinator& Coordinator, const ThreadInfo& Info)
{
    std::this_thread::sleep_for(ToMilliseconds(Info.DelaySeconds));
    PrintMessage("写线程 " + std::to_string(Info.SerialNumber) + " 发出写请求。");

    Coordinator.EnterWrite();
    PrintMessage("写线程 " + std::to_string(Info.SerialNumber) + " 开始写文件。");
    std::this_thread::sleep_for(ToMilliseconds(Info.PersistSeconds));
    PrintMessage("写线程 " + std::to_string(Info.SerialNumber) + " 结束写文件。");
    Coordinator.LeaveWrite();
}

bool ReadThreadInfo(const std::string& FileName, std::vector<ThreadInfo>& Threads)
{
    std::ifstream InputFile(FileName);
    if (!InputFile)
    {
        std::cout << "打开文件 \"" << FileName << "\" 失败。\n";
        return false;
    }

    std::string Line;
    int LineNumber = 0;
    while (std::getline(InputFile, Line))
    {
        ++LineNumber;
        std::istringstream LineBuffer(Line);
        ThreadInfo Info{};
        if (!(LineBuffer >> Info.SerialNumber >> Info.EntityType >> Info.DelaySeconds >> Info.PersistSeconds))
        {
            if (!Line.empty())
            {
                std::cout << "跳过格式无效的第 " << LineNumber << " 行。\n";
            }
            continue;
        }

        const char Entity = static_cast<char>(std::toupper(static_cast<unsigned char>(Info.EntityType)));
        if ((Entity != 'R' && Entity != 'W') || Info.DelaySeconds < 0.0 || Info.PersistSeconds < 0.0)
        {
            std::cout << "跳过内容无效的第 " << LineNumber << " 行。\n";
            continue;
        }

        Info.EntityType = Entity;
        Threads.push_back(Info);
        if (static_cast<int>(Threads.size()) >= MaximumThreadCount)
        {
            std::cout << "线程数量达到上限 " << MaximumThreadCount << "，后续行不再读取。\n";
            break;
        }
    }

    return !Threads.empty();
}

void RunReaderPriority(const std::vector<ThreadInfo>& Threads)
{
    ReaderWriterCoordinator Coordinator;
    std::vector<std::thread> Workers;
    Workers.reserve(Threads.size());

    for (const ThreadInfo& Info : Threads)
    {
        if (Info.EntityType == 'R')
        {
            Workers.emplace_back(RunReader, std::ref(Coordinator), std::cref(Info));
        }
        else
        {
            Workers.emplace_back(RunWriter, std::ref(Coordinator), std::cref(Info));
        }
    }

    for (std::thread& Worker : Workers)
    {
        Worker.join();
    }
    std::cout << "所有读写线程均已结束。\n";
}
}  // namespace

int main(int ArgumentCount, char* ArgumentValues[])
{
    const std::string FileName = ArgumentCount > 1 ? ArgumentValues[1] : "input.txt";
    std::vector<ThreadInfo> Threads;
    if (!ReadThreadInfo(FileName, Threads))
    {
        std::cout << "文件应包含：线程序号、线程类型（R/W）、延迟秒数、读写持续秒数。\n";
        return 1;
    }

    RunReaderPriority(Threads);
    return 0;
}
